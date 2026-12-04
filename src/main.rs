use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::env;

use reqwest::Client;
use scraper::{Html, Selector};
use serde::Serialize;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;
use url::Url;
use dotenvy;

#[derive(Clone)]
struct CachedBasePage {
    status: u16,
    links: Option<Arc<Vec<String>>>,
}

#[derive(Serialize)]
struct CrawlRecord {
    url: String,
    status: String,
}

struct SharedState {
    visited_urls: HashSet<String>,
    queued_urls: HashSet<String>,
    to_visit: VecDeque<String>,
    page_cache: HashMap<String, CachedBasePage>,
    records: Vec<CrawlRecord>,
}

struct Crawler {
    client: Client,
    base_url: Url,
    semaphore: Arc<Semaphore>,
    state: Arc<Mutex<SharedState>>,
}

impl Crawler {
    fn new(start_url: &str, max_concurrency: usize) -> Result<Self, Box<dyn Error>> {
        let base_url = Url::parse(start_url)?;
        let start_str = base_url.to_string();

        let mut queued_urls = HashSet::new();
        queued_urls.insert(start_str.clone());

        let mut to_visit = VecDeque::new();
        to_visit.push_back(start_str);

        let client = Client::builder().timeout(Duration::from_secs(10)).build()?;

        let initial_state = SharedState {
            visited_urls: HashSet::new(),
            queued_urls: queued_urls,
            to_visit: to_visit,
            page_cache: HashMap::new(),
            records: Vec::new(),
        };

        Ok(Crawler {
            client: client,
            base_url,
            semaphore: Arc::new(Semaphore::new(max_concurrency.max(1))),
            state: Arc::new(Mutex::new(initial_state)),
        })
    }

    fn without_fragment(url: &Url) -> String {
        let mut clean = url.clone();
        clean.set_fragment(None);
        clean.to_string()
    }

    fn extract_links_from_html(&self, page_url: &Url, body: &str) -> Vec<String> {
        let document = Html::parse_document(body);
        let selector = Selector::parse("a[href]").unwrap();

        document
            .select(&selector)
            .filter_map(|element| element.value().attr("href"))
            .map(str::trim)
            .filter(|href| !href.is_empty())
            .filter_map(|href| page_url.join(href).ok())
            .filter(|resolved| matches!(resolved.scheme(), "http" | "https"))
            .filter(|resolved| resolved.host_str() == self.base_url.host_str())
            .map(|mut resolved| {
                resolved.set_fragment(None);
                resolved.to_string()
            })
            .collect()
    }

    async fn get_or_fetch_base_page(&self, cache_key: &str, parsed_url: &Url) -> Result<CachedBasePage, reqwest::Error> {
        {
            let guard = self.state.lock().await;
            if let Some(cached) = guard.page_cache.get(cache_key) {
                return Ok(cached.clone());
            }
        }

        let _permit = self.semaphore.acquire().await.expect("semaphone closed");

        {
            let guard = self.state.lock().await;
            if let Some(cached) = guard.page_cache.get(cache_key) {
                return Ok(cached.clone());
            }
        }

        let resp = self.client.get(cache_key).send().await?;
        let status = resp.status().as_u16();

        let is_html = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|ct| ct.contains("text/html"))
            .unwrap_or(true);

        let links = if resp.status().is_success() && is_html {
            let text = resp.text().await?;
            let base_parsed = Url::parse(&cache_key).unwrap_or_else(|_| parsed_url.clone());
            let extracted = self.extract_links_from_html(&base_parsed, &text);
            Some(Arc::new(extracted))
        } else {
            None
        };

        let page = CachedBasePage {
            status,
            links,
        };
        {
            let mut guard = self.state.lock().await;
            guard.page_cache.insert(cache_key.to_string(), page.clone());
        }
        Ok(page)
    }

    async fn process_url(&self, url: String) {
        {
            let mut guard = self.state.lock().await;
            guard.queued_urls.remove(&url);
            if !guard.visited_urls.insert(url.clone()) {
                return;
            }
        }
        let Ok(current_url) = Url::parse(&url) else {
            return;
        };

        let cache_key = Self::without_fragment(&current_url);

        match self.get_or_fetch_base_page(&cache_key, &current_url).await {
            Ok(page) => {
                let mut guard = self.state.lock().await;
                guard.records.push(CrawlRecord { 
                    url, 
                    status: page.status.to_string() 
                });
                if let Some(links) = page.links {
                    for link in links.iter() {
                        if !guard.visited_urls.contains(link)
                            && guard.queued_urls.insert(link.clone())
                        {
                            guard.to_visit.push_back(link.clone());
                        }
                    }
                }
            }
            Err(e) => {
                eprintln!("Error fetching {}: {}", url, e);
                let mut guard = self.state.lock().await;
                guard.records.push(CrawlRecord {
                    url,
                    status: "ERROR".to_string(),
                });
            }
        }
    }

    async fn crawl(self: Arc<Self>) {
        let mut tasks = JoinSet::new();

        loop {
            let next_url = {
                let mut guard = self.state.lock().await;
                guard.to_visit.pop_front()
            };
            
            if let Some(url) = next_url {
                let crawler = self.clone();
                tasks.spawn(async move {
                    crawler.process_url(url).await;
                });
            } else if let Some(joined) = tasks.join_next().await {
                if let Err(e) = joined {
                    eprintln!("Worker task panicked: {}", e);
                }
            } else {
                break;
            }
        }
    }

    async fn write_csv(&self, path: &str) -> Result<(), Box<dyn Error>> {
        let mut records_snapshot: Vec<(String, String)> = {
            let guard = self.state.lock().await;
            guard
                .records
                .iter()
                .map(|r| (r.url.clone(), r.status.clone()))
                .collect()
        };
        records_snapshot.sort_by(|a, b| {
            let rank = |s: &str| match s.parse::<u16>() {
                Ok(code) => (0_u8, code),
                Err(_) => (1_u8, u16::MAX),
            };
            rank(&a.1).cmp(&rank(&b.1)).then_with(|| a.0.cmp(&b.0))
        });

        let mut writer = csv::Writer::from_path(path)?;
        for (url, status) in records_snapshot {
            writer.serialize(CrawlRecord { url, status })?;
        }
        writer.flush()?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    dotenvy::dotenv().ok();
    let url = env::var("URL").expect("url must be set");
    let start = Instant::now();
    let max_concurrency = 32;
    let crawler = Arc::new(Crawler::new(&url, max_concurrency)?);
    Arc::clone(&crawler).crawl().await;
    println!("Elapsed: {:?}", start.elapsed());
    crawler.write_csv("crawl_results.csv").await?;
    Ok(())
}