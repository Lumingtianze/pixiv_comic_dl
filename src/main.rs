use anyhow::{bail, Context, Result};
#[cfg(feature = "oss")]
use {
    aws_config::meta::region::RegionProviderChain, aws_config::BehaviorVersion,
    aws_sdk_s3::config::Region, aws_sdk_s3::primitives::ByteStream,
};
use chrono::{SecondsFormat, Utc};
use chrono_tz::Asia::Tokyo;
use clap::Parser;
use futures::StreamExt;
use image::{codecs::{avif::AvifEncoder, jpeg::JpegEncoder, webp::WebPEncoder}, imageops, GenericImageView, ImageFormat, RgbaImage};
use mozjpeg::{ColorSpace, Compress};
use reqwest::header::{self, HeaderMap};
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs;
use tokio::sync::Mutex;
use tokio_stream;
use url::form_urlencoded;

// --- 命令行参数定义 ---
#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
struct Cli {
    #[clap(short, long, value_name = "FILE", default_value = "config.toml")]
    config: PathBuf,
    #[clap(short, long)]
    daemon: bool,
    #[clap(long, value_name = "FILE_PATH")]
    log: Option<Option<PathBuf>>,
}

// --- 配置文件结构 ---
#[derive(Deserialize, Debug, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum ImageFormatType { Webp, Jpeg, Mozjpeg, Avif, }

#[derive(Deserialize, Debug, Clone, Copy)]
struct ImageOutputConfig {
    format: ImageFormatType,
    quality: Option<u8>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
struct Config {
    download_concurrent_limit: usize,
    task_concurrent_limit: usize,
    subscriptions: Vec<String>,
    cookie: Option<String>,
    #[serde(default)]
    daemon: Option<DaemonConfig>,
    output: StorageConfig,
    image_output: Option<ImageOutputConfig>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
struct DaemonConfig {
    interval_seconds: u64,
}

#[derive(Deserialize, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StorageConfig {
    Local {
        path: String,
    },
    #[cfg(feature = "oss")]
    S3 {
        endpoint: String,
        bucket: String,
        region: String,
        access_key_id: String,
        secret_access_key: String,
        base_path: Option<String>,
    },
}

enum StorageClient {
    Local {
        root: PathBuf,
    },
    #[cfg(feature = "oss")]
    S3 {
        client: aws_sdk_s3::Client,
        bucket: String,
        base_path: String,
    },
}

// 对象存储
impl StorageClient {
    async fn new(config: &StorageConfig) -> Result<Self> {
        match config {
            StorageConfig::Local { path } => Ok(StorageClient::Local {
                root: PathBuf::from(path),
            }),
            #[cfg(feature = "oss")]
            StorageConfig::S3 {
                endpoint,
                bucket,
                region,
                access_key_id,
                secret_access_key,
                base_path,
            } => {
                let region_provider = RegionProviderChain::first_try(Region::new(region.clone()));
                let creds = aws_sdk_s3::config::Credentials::new(
                    access_key_id,
                    secret_access_key,
                    None,
                    None,
                    "Static",
                );
                let sdk_config = aws_config::defaults(BehaviorVersion::latest())
                    .region(region_provider)
                    .credentials_provider(creds)
                    .endpoint_url(endpoint)
                    .load()
                    .await;
                let client = aws_sdk_s3::Client::new(&sdk_config);
                println!("[信息] S3/OSS 客户端初始化成功，目标存储桶: {}", bucket);
                Ok(StorageClient::S3 {
                    client,
                    bucket: bucket.clone(),
                    base_path: base_path.clone().unwrap_or_default(),
                })
            }
        }
    }

    async fn save(&self, key: &Path, data: Vec<u8>) -> Result<()> {
        match self {
            StorageClient::Local { root } => {
                let full_path = root.join(key);
                if let Some(parent) = full_path.parent() {
                    fs::create_dir_all(parent).await?;
                }
                fs::write(&full_path, data).await?;
                Ok(())
            }
            #[cfg(feature = "oss")]
            StorageClient::S3 {
                client,
                bucket,
                base_path,
            } => {
                let full_key = Path::new(base_path).join(key);
                let stream = ByteStream::from(data);
                client
                    .put_object()
                    .bucket(bucket)
                    .key(full_key.to_string_lossy())
                    .body(stream)
                    .send()
                    .await?;
                Ok(())
            }
        }
    }

    async fn read_to_vec(&self, key: &Path) -> Result<Option<Vec<u8>>> {
        match self {
            StorageClient::Local { root } => {
                let full_path = root.join(key);
                if !fs::try_exists(&full_path).await? {
                    return Ok(None);
                }
                Ok(Some(fs::read(&full_path).await?))
            }
            #[cfg(feature = "oss")]
            StorageClient::S3 {
                client,
                bucket,
                base_path,
            } => {
                let full_key = Path::new(base_path).join(key);
                match client
                    .get_object()
                    .bucket(bucket)
                    .key(full_key.to_string_lossy())
                    .send()
                    .await
                {
                    Ok(resp) => Ok(Some(resp.body.collect().await?.into_bytes().to_vec())),
                    Err(sdk_err) => match sdk_err.into_service_error() {
                        e if e.is_no_such_key() => Ok(None),
                        e => Err(e.into()),
                    },
                }
            }
        }
    }
}


// --- API 结构体定义 ---
#[derive(Deserialize, Debug)]
struct SearchWork { id: u64 }
#[derive(Deserialize, Debug)]
struct SearchData { official_works: Vec<SearchWork> }
#[derive(Deserialize, Debug)]
struct SearchResponse { data: SearchData }
#[derive(Debug, Serialize, Deserialize)]
struct WorkV5ApiResponse { data: WorkV5Data }
#[derive(Debug, Serialize, Deserialize)]
struct WorkV5Data { official_work: WorkV5 }
#[derive(Debug, Serialize, Deserialize)]
struct Category { name: String }
#[derive(Debug, Serialize, Deserialize)]
struct Tag { name: String }
#[derive(Debug, Serialize, Deserialize)]
struct MagazineImage { main: String }
#[derive(Debug, Serialize, Deserialize)]
struct Magazine { name: String, image: MagazineImage }
#[derive(Debug, Serialize, Deserialize)]
struct WorkImage { main_big: String, main: String, thumbnail: String }
#[derive(Debug, Serialize, Deserialize)]
struct WorkV5 {
    id: u64,
    name: String,
    author: String,
    description: String,
    like_count: u64,
    pixiv_comic_badge: bool,
    stories_count: u32,
    image: WorkImage,
    categories: Vec<Category>,
    magazine: Magazine,
    tags: Vec<Tag>,
}
#[derive(Serialize, Deserialize, Debug, Default)]
struct DownloadLog { manga_id: u64, manga_title: String, chapters: HashMap<String, ChapterLog> }
#[derive(Serialize, Deserialize, Debug, Clone)]
struct ChapterLog { title: String, completed: bool }
#[derive(Deserialize, Debug)]
struct EpisodesV2Response { data: EpisodesV2Data }
#[derive(Deserialize, Debug)]
struct EpisodesV2Data { episodes: Vec<EpisodeContainer> }
#[derive(Deserialize, Debug, Clone)]
struct EpisodeContainer { state: String, episode: Option<Episode> }
#[derive(Deserialize, Debug, Clone)]
struct Episode { id: u64, numbering_title: String, sub_title: Option<String>, sales_type: String }
#[derive(Deserialize, Debug)]
struct ReadV4ApiResponse { data: ReadV4Data }
#[derive(Deserialize, Debug)]
struct ReadV4Data { reading_episode: ReadingEpisode }
#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ReadingEpisode { pages: Vec<Page> }
#[derive(Deserialize, Debug, Clone)]
struct Page { url: String, key: String, width: u32, height: u32, gridsize: u32 }


// --- 图像处理和辅助函数 ---
const STATIC_KEY: &str = "4wXCKprMMoxnyJ3PocJFs4CYbfnbazNe";
struct XorShift128 { s: [u32; 4] }
impl XorShift128 {
    fn new(seed: [u32; 4]) -> Self { let mut s = seed; if s.iter().all(|&x| x == 0) { s[0] = 1; } Self { s } }
    fn next(&mut self) -> u32 { let s1 = self.s[1]; let result = s1.wrapping_mul(5).rotate_left(7).wrapping_mul(9); let t = s1.wrapping_shl(9); self.s[2] ^= self.s[0]; self.s[3] ^= self.s[1]; self.s[1] ^= self.s[2]; self.s[0] ^= self.s[3]; self.s[2] ^= t; self.s[3] = self.s[3].rotate_left(11); result }
}
fn get_unshuffle_map(grid_cols: u32, grid_rows: u32, dynamic_key: &str) -> Result<Vec<Vec<u32>>> { let combined_key = format!("{}{}", STATIC_KEY, dynamic_key); let hash_result = Sha256::digest(combined_key.as_bytes()); let seed_bytes: [u8; 16] = hash_result[0..16].try_into()?; let seed_u32 = [ u32::from_le_bytes(seed_bytes[0..4].try_into()?), u32::from_le_bytes(seed_bytes[4..8].try_into()?), u32::from_le_bytes(seed_bytes[8..12].try_into()?), u32::from_le_bytes(seed_bytes[12..16].try_into()?), ]; let mut prng = XorShift128::new(seed_u32); for _ in 0..100 { prng.next(); } let mut unshuffle_map_2d = vec![vec![0; grid_cols as usize]; grid_rows as usize]; for y in 0..grid_rows as usize { let mut shuffled_indices: Vec<u32> = (0..grid_cols).collect(); for i in (1..grid_cols).rev() { let j = (prng.next() % (i + 1)) as usize; shuffled_indices.swap(i as usize, j); } for (original_pos, &shuffled_pos) in shuffled_indices.iter().enumerate() { unshuffle_map_2d[y][shuffled_pos as usize] = original_pos as u32; } } Ok(unshuffle_map_2d) }
fn unshuffle_image(scrambled_data: &[u8], page: &Page) -> Result<RgbaImage> {
    let scrambled_img = image::load_from_memory_with_format(scrambled_data, ImageFormat::Jpeg)?.to_rgba8();
    let (width, height) = (page.width, page.height);
    let grid_size = page.gridsize;
    let mut unscrambled_img = RgbaImage::new(width, height);
    let num_blocks_h = width / grid_size;
    let num_blocks_v = height / grid_size;
    let unshuffle_map = get_unshuffle_map(num_blocks_h, num_blocks_v, &page.key)?;
    for y_block in 0..num_blocks_v {
        for x_block in 0..num_blocks_h {
            let src_x_block = unshuffle_map[y_block as usize][x_block as usize];
            let src_x = src_x_block * grid_size;
            let src_y = y_block * grid_size;
            let dest_x = x_block * grid_size;
            let dest_y = y_block * grid_size;
            let block_buffer = scrambled_img.view(src_x, src_y, grid_size, grid_size).to_image();
            imageops::replace(&mut unscrambled_img, &block_buffer, dest_x.into(), dest_y.into());
        }
    }
    let remaining_width = width % grid_size;
    if remaining_width > 0 { let edge_x = num_blocks_h * grid_size; imageops::replace(&mut unscrambled_img, &scrambled_img.view(edge_x, 0, remaining_width, height).to_image(), edge_x.into(), 0); }
    let remaining_height = height % grid_size;
    if remaining_height > 0 { let edge_y = num_blocks_v * grid_size; imageops::replace(&mut unscrambled_img, &scrambled_img.view(0, edge_y, width, remaining_height).to_image(), 0, edge_y.into()); }
    Ok(unscrambled_img)
}

fn encode_image(img: &RgbaImage, config: Option<&ImageOutputConfig>) -> Result<(Vec<u8>, &'static str)> {
    let (format, quality_opt) = config.map_or((ImageFormatType::Webp, None), |c| (c.format, c.quality));

    match format {
        ImageFormatType::Webp => {
            let mut buffer = std::io::Cursor::new(Vec::new());
            img.write_with_encoder(WebPEncoder::new_lossless(&mut buffer))?;
            Ok((buffer.into_inner(), "webp"))
        },
        ImageFormatType::Jpeg => {
            let mut buffer = std::io::Cursor::new(Vec::new());
            let quality = quality_opt.unwrap_or(90).max(0).min(100);
            // [修复] 在编码为 JPEG 前，必须将 RGBA 图像转换为 RGB 图像以移除 Alpha 通道
            let rgb_img = image::DynamicImage::ImageRgba8(img.clone()).into_rgb8();
            rgb_img.write_with_encoder(JpegEncoder::new_with_quality(&mut buffer, quality))?;
            Ok((buffer.into_inner(), "jpg"))
        },
        ImageFormatType::Mozjpeg => {
            let quality = quality_opt.unwrap_or(90).max(0).min(100) as f32;
            let (width, height) = img.dimensions();

            let rgb_pixels: Vec<u8> = img.pixels().flat_map(|p| [p[0], p[1], p[2]]).collect();

            let mut comp = Compress::new(ColorSpace::JCS_RGB);
            comp.set_size(width as usize, height as usize);
            comp.set_quality(quality);

            let mut comp_started = comp.start_compress(Vec::new())?; 
            comp_started.write_scanlines(&rgb_pixels)?;

            let jpeg_data = comp_started.finish()?;
            Ok((jpeg_data, "jpg"))
        },
        ImageFormatType::Avif => {
            let mut buffer = std::io::Cursor::new(Vec::new());
            let quality = quality_opt.unwrap_or(80).max(0).min(100);
            let speed = 8;
            img.write_with_encoder(AvifEncoder::new_with_speed_quality(&mut buffer, speed, 100 - quality))?;
            Ok((buffer.into_inner(), "avif"))
        }
    }
}
fn sanitize_filename(name: &str) -> String { name.replace(&['/', '\\', ':', '*', '?', '"', '<', '>', '|'][..], "_") }
fn strip_html(html: &str) -> String {
    let text_with_newlines = regex::Regex::new(r"(?i)<br\s*/?>").unwrap().replace_all(html, "\n");
    let without_tags = regex::Regex::new(r"<[^>]*>").unwrap().replace_all(&text_with_newlines, "");
    let single_spaced = regex::Regex::new(r"[ \t\r\n]+").unwrap().replace_all(without_tags.trim(), " ");
    single_spaced.to_string()
}
async fn get_salt_from_viewer(client: &reqwest::Client, episode_id: u64) -> Result<String> { let viewer_url = format!("https://comic.pixiv.net/viewer/stories/{}", episode_id); let html_content = client.get(&viewer_url).send().await?.text().await?; let document = Html::parse_document(&html_content); let selector = Selector::parse("script#__NEXT_DATA__").map_err(|e| anyhow::anyhow!("Failed to parse selector: {}", e))?; let script_tag = document.select(&selector).next().context("Could not find '__NEXT_DATA__' script tag")?; let json_str = script_tag.inner_html(); let json: serde_json::Value = serde_json::from_str(&json_str)?; let salt = json["props"]["pageProps"]["salt"].as_str().context("Could not find 'salt' in '__NEXT_DATA__'")?.to_string(); Ok(salt) }
fn generate_auth_headers(salt: &str) -> (String, String) { let now = Utc::now().with_timezone(&Tokyo); let client_time = now.to_rfc3339_opts(SecondsFormat::Secs, false); let data_to_hash = format!("{}{}", client_time, salt); let hasher = Sha256::digest(data_to_hash.as_bytes()); let client_hash = format!("{:x}", hasher); (client_time, client_hash) }


// --- 下载逻辑 ---
async fn download_episode(storage: &StorageClient, http_client: &reqwest::Client, semaphore: Arc<tokio::sync::Semaphore>, episode_id: u64, episode_title: &str, base_key: &Path, salt: &str, image_output_config: Option<ImageOutputConfig>) -> Result<bool> {
    let (client_time, client_hash) = generate_auth_headers(salt);
    let frames_url = format!("https://comic.pixiv.net/api/app/episodes/{}/read_v4", episode_id);
    let frames_res = http_client.get(&frames_url).header("X-Client-Time", client_time).header("X-Client-Hash", client_hash).send().await?.json::<ReadV4ApiResponse>().await?;
    let pages = frames_res.data.reading_episode.pages;
    let expected_page_count = pages.len();
    println!("[处理] '{}' 共有 {} 页。", episode_title, expected_page_count);
    if expected_page_count == 0 { return Ok(true); }
    let successful_saves = Arc::new(Mutex::new(0));
    let errors = Arc::new(Mutex::new(Vec::new()));
    let page_stream = tokio_stream::iter(pages.into_iter().enumerate());
    page_stream.for_each_concurrent(None, |(i, page)| {
        let http_client = http_client.clone();
        let base_key = base_key.to_path_buf();
        let successful_saves = Arc::clone(&successful_saves);
        let errors = Arc::clone(&errors);
        let semaphore = Arc::clone(&semaphore);
        let storage = &*storage;

        async move {
            let task = async {
                let page_num = i + 1;
                 let _permit = semaphore.acquire().await.unwrap();
                let scrambled_bytes = http_client.get(&page.url).header("x-cobalt-thumber-parameter-gridshuffle-key", &page.key).send().await?.bytes().await?;

                let (img_bytes, extension) = tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, &'static str)> {
                    let unscrambled_img = unshuffle_image(&scrambled_bytes, &page)?;
                    encode_image(&unscrambled_img, image_output_config.as_ref())
                }).await??;
                
                let file_key = base_key.join(format!("{:03}.{}", page_num, extension));
                storage.save(&file_key, img_bytes).await?;
                let mut count = successful_saves.lock().await; *count += 1;
                Ok::<(), anyhow::Error>(())
            };
            if let Err(e) = task.await { let mut errors_guard = errors.lock().await; errors_guard.push(e); }
        }
    }).await;
    let final_count = *successful_saves.lock().await;
    let final_errors = errors.lock().await;
    if !final_errors.is_empty() { eprintln!("[验证失败] '{}' 下载出现错误 (成功 {} / 预期 {})。", episode_title, final_count, expected_page_count); final_errors.iter().for_each(|e| eprintln!("  - 失败原因: {}", e)); return Ok(false); }
    if final_count != expected_page_count { eprintln!("[验证失败] '{}' 下载未完成 (成功 {} / 预期 {})。", episode_title, final_count, expected_page_count); return Ok(false); }
    println!("[验证成功] '{}' 所有页码已下载。", episode_title);
    Ok(true)
}

// --- 主任务循环 ---
async fn run_tasks(config: &Config, http_client: &reqwest::Client, storage: &Arc<StorageClient>) -> Result<()> {
    println!("--- 开始执行 Pixiv Comic 下载任务 ---");
    let download_semaphore = Arc::new(tokio::sync::Semaphore::new(
        if config.download_concurrent_limit == 0 {
            tokio::sync::Semaphore::MAX_PERMITS
        } else {
            config.download_concurrent_limit
        },
    ));

    for keyword in &config.subscriptions {
        println!("\n========================================\n处理订阅关键词: '{}'\n========================================", keyword);
        let encoded_keyword: String = form_urlencoded::byte_serialize(keyword.as_bytes()).collect();
        let search_url = format!("https://comic.pixiv.net/api/app/works/search/v2/{}?page=1", encoded_keyword);
        let response = http_client.get(&search_url).send().await.context("搜索请求失败")?;
        if !response.status().is_success() { eprintln!("[错误] 搜索 '{}' 时服务器返回非成功状态: {}", keyword, response.status()); continue; }
        let search_res = response.json::<SearchResponse>().await.context("解析搜索响应失败")?;
        let search_work = match search_res.data.official_works.into_iter().next() { Some(work) => work, None => { println!("[警告] 未能通过关键词 '{}' 找到任何漫画。", keyword); continue; } };
        
        let work_v5_url = format!("https://comic.pixiv.net/api/app/works/v5/{}", search_work.id);
        let mut manga_info = http_client.get(&work_v5_url).send().await?.json::<WorkV5ApiResponse>().await?.data.official_work;
        println!(">>> 找到漫画: '{}' by '{}' (ID: {})", manga_info.name, manga_info.author, manga_info.id);
        
        manga_info.description = strip_html(&manga_info.description);
        let manga_key = PathBuf::from(sanitize_filename(&manga_info.name));

        storage.save(&manga_key.join("info.json"), serde_json::to_string_pretty(&manga_info)?.into_bytes()).await?;
        
		let cover_url = &manga_info.image.main_big;
        let cover_path = cover_url.split('?').next().unwrap_or(cover_url);
        let cover_ext = Path::new(cover_path).extension().and_then(|s| s.to_str()).unwrap_or("jpg");
        let cover_key = manga_key.join(format!("cover.{}", cover_ext));
        
        if storage.read_to_vec(&cover_key).await?.is_none() {
            println!("[下载] 封面...");
            storage.save(&cover_key, http_client.get(cover_url).send().await?.bytes().await?.to_vec()).await?;
            println!("[保存] 封面成功");
        }

        let log_key = manga_key.join("download_log.json");
        let log_data = storage.read_to_vec(&log_key).await?;
        let log = Arc::new(Mutex::new(if let Some(data) = log_data { serde_json::from_slice(&data)? } else { DownloadLog { manga_id: manga_info.id, manga_title: manga_info.name.clone(), chapters: HashMap::new() } }));
        
        let episodes_url = format!("https://comic.pixiv.net/api/app/works/{}/episodes/v2?order=desc", manga_info.id);
        let episodes_res = http_client.get(&episodes_url).send().await?.json::<EpisodesV2Response>().await?;
        let readable_episodes: Vec<_> = episodes_res.data.episodes.into_iter().filter_map(|ec| if ec.state == "readable" { ec.episode.filter(|ep| ep.sales_type == "free") } else { None }).collect();
        if readable_episodes.is_empty() { println!("[信息] 未找到可下载的免费章节。"); continue; }
        println!("[信息] 找到 {} 个免费章节。", readable_episodes.len());
        let salt = get_salt_from_viewer(http_client, readable_episodes[0].id).await?;
        let chapter_tasks: Vec<_> = readable_episodes.into_iter().map(|episode| {
            let storage = Arc::clone(&storage);
            let http_client = http_client.clone();
            let manga_key = manga_key.clone();
            let log = Arc::clone(&log);
            let download_semaphore = Arc::clone(&download_semaphore);
            let salt = salt.clone();
            let image_output_config = config.image_output;
            async move {
                let episode_id_str = episode.id.to_string();
                let episode_title = format!("{} {}", episode.numbering_title, episode.sub_title.unwrap_or_default()).trim().to_string();
                if let Some(chapter_log) = log.lock().await.chapters.get(&episode_id_str) {
                    if chapter_log.completed { println!("[跳过] '{}' 已在日志中标记完成。", episode_title); return; }
                }
                println!("[任务] 开始处理 '{}'", episode_title);
                let episode_base_key = manga_key.join(sanitize_filename(&episode_title));
                match download_episode(&storage, &http_client, Arc::clone(&download_semaphore), episode.id, &episode_title, &episode_base_key, &salt, image_output_config).await {
                    Ok(true) => { let mut lg = log.lock().await; lg.chapters.insert(episode_id_str, ChapterLog { title: episode_title.clone(), completed: true }); }
                    Err(e) => eprintln!("[错误] 处理 '{}' 失败: {}", episode_title, e),
                    _ => {}
                }
            }
        }).collect();
        let task_limit = if config.task_concurrent_limit == 0 { None } else { Some(config.task_concurrent_limit) };
        tokio_stream::iter(chapter_tasks).for_each_concurrent(task_limit, |task| task).await;
        println!("[日志] 正在将下载记录写回存储...");
        storage.save(&log_key, serde_json::to_string_pretty(&*log.lock().await)?.into_bytes()).await?;
        println!("[日志] 写回成功。");
    }
    println!("\n--- 所有任务执行完毕！ ---");
    Ok(())
}

// --- 守护进程和主函数入口 ---
#[cfg(unix)]
async fn daemon_main_loop(config_path: PathBuf) -> Result<()> {
    let config_str = fs::read_to_string(&config_path).await?;
    let config: Config = toml::from_str(&config_str)?;
    let interval = config.daemon.as_ref().context("[daemon] section missing in config")?.interval_seconds;
    let storage = Arc::new(StorageClient::new(&config.output).await?);
    let http_client = build_http_client(&config.cookie)?;
    loop {
        println!("\n--- [{}] 开始新一轮检查 ---", Utc::now().with_timezone(&Tokyo).to_rfc2822());
        if let Err(e) = run_tasks(&config, &http_client, &storage).await { eprintln!("[错误] 守护进程任务执行失败: {}", e); }
        tokio::time::sleep(Duration::from_secs(interval)).await;
    }
}
fn build_http_client(cookie: &Option<String>) -> Result<reqwest::Client> {
    let mut headers = HeaderMap::new();
    headers.insert(header::USER_AGENT, "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0".parse()?);
    headers.insert(header::REFERER, "https://comic.pixiv.net/".parse()?);
    headers.insert("X-Requested-With", "pixivcomic".parse()?);
    if let Some(c) = cookie { headers.insert(header::COOKIE, c.parse()?); }
    Ok(reqwest::Client::builder().default_headers(headers).timeout(Duration::from_secs(60)).build()?)
}
#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config_str = fs::read_to_string(&cli.config).await?;
    let config: Config = toml::from_str(&config_str)?;
    if cli.daemon {
        #[cfg(unix)] {
            if config.daemon.is_none() { bail!("已通过命令行启用守护进程模式，但配置文件 '{}' 中缺少 [daemon] 配置节。", cli.config.to_string_lossy()); }
            let default_log_path = std::env::temp_dir().join("pixiv_comic_dl.log");
            let log_file = match cli.log { Some(Some(path)) => std::fs::File::create(path)?, Some(None) => std::fs::File::create(default_log_path)?, None => std::fs::File::create("/dev/null")?, };
            let stderr = log_file.try_clone()?;
            let daemonize = daemonize::Daemonize::new().pid_file("/tmp/.pixiv_comic_dl.pid").working_directory("/").stdout(log_file).stderr(stderr);
            match daemonize.start() {
                Ok(_) => { println!("已进入守护进程模式。"); if let Err(e) = daemon_main_loop(cli.config).await { eprintln!("守护进程主循环异常退出: {}", e); } }
                Err(e) => eprintln!("守护进程启动失败: {}", e),
            }
        }
        #[cfg(not(unix))] { bail!("守护进程模式 (-d, --daemon) 仅在 Unix-like 系统上受支持。"); }
    } else {
        let storage = Arc::new(StorageClient::new(&config.output).await?);
        let http_client = build_http_client(&config.cookie)?;
        run_tasks(&config, &http_client, &storage).await?;
    }
    Ok(())
}
