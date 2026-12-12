use serde::Deserialize;

use crate::error::{Error, Result};

#[derive(Debug, Clone, Deserialize)]
pub struct DanmuHost {
    pub host: String,
    pub port: u16,
    pub wss_port: u16,
    pub ws_port: u16,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DanmuInfoData {
    pub group: Option<String>,
    pub business_id: Option<i64>,
    pub refresh_row_factor: Option<f64>,
    pub refresh_rate: Option<i64>,
    pub max_delay: Option<i64>,
    pub token: String,
    pub host_list: Vec<DanmuHost>,
}

#[derive(Debug, Clone)]
pub struct DanmuConf {
    pub key: String,
    pub host: String,
    pub port: u16,
    pub wss_port: u16,
    pub address: String,
    pub raw: DanmuInfoData,
}

#[derive(Debug, Deserialize)]
struct ApiResponse<T> {
    code: i64,
    #[serde(default)]
    message: String,
    data: Option<T>,
}

#[derive(Debug, Deserialize)]
struct RoomInitData {
    room_id: u64,
}

pub async fn get_conf(room_id: u64) -> Result<DanmuConf> {
    let client = reqwest::Client::new();
    get_conf_with_client(&client, room_id).await
}

pub async fn get_conf_with_client(client: &reqwest::Client, room_id: u64) -> Result<DanmuConf> {
    let url = format!(
        "https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo?id={room_id}&type=0"
    );
    let resp: ApiResponse<DanmuInfoData> = client.get(&url).send().await?.json().await?;
    if resp.code != 0 {
        return Err(Error::Api {
            code: resp.code,
            message: resp.message,
        });
    }
    let data = resp.data.ok_or_else(|| Error::Api {
        code: resp.code,
        message: "missing data in getDanmuInfo".to_string(),
    })?;
    let first_host = data.host_list.first().ok_or_else(|| Error::Api {
        code: resp.code,
        message: "empty host_list in getDanmuInfo".to_string(),
    })?;

    let address = format!("wss://{}/sub", first_host.host);
    Ok(DanmuConf {
        key: data.token.clone(),
        host: first_host.host.clone(),
        port: first_host.port,
        wss_port: first_host.wss_port,
        address,
        raw: data,
    })
}

pub async fn get_room_id(short_id: u64) -> Result<u64> {
    let client = reqwest::Client::new();
    get_room_id_with_client(&client, short_id).await
}

pub async fn get_room_id_with_client(client: &reqwest::Client, short_id: u64) -> Result<u64> {
    let url = format!("https://api.live.bilibili.com/room/v1/Room/mobileRoomInit?id={short_id}");
    let resp: ApiResponse<RoomInitData> = client.get(&url).send().await?.json().await?;
    if resp.code != 0 {
        return Err(Error::Api {
            code: resp.code,
            message: resp.message,
        });
    }
    let data = resp.data.ok_or_else(|| Error::Api {
        code: resp.code,
        message: "missing data in mobileRoomInit".to_string(),
    })?;
    Ok(data.room_id)
}
