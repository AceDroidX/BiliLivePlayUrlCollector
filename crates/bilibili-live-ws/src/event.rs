use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum LiveEvent {
    Open,
    Live,
    Heartbeat(u32),
    Message {
        cmd: Option<String>,
        raw: Value,
    },
    Timeout,
    Close,
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomChangeEvent {
    pub title: Option<String>,
    pub area_id: Option<i64>,
    pub parent_area_id: Option<i64>,
    pub area_name: Option<String>,
    pub parent_area_name: Option<String>,
}

impl LiveEvent {
    pub fn from_message(raw: Value) -> Self {
        let cmd = raw
            .get("cmd")
            .and_then(Value::as_str)
            .or_else(|| {
                raw.get("msg")
                    .and_then(|m| m.get("cmd"))
                    .and_then(Value::as_str)
            })
            .map(|c| {
                if c.contains("DANMU_MSG") {
                    "DANMU_MSG".to_string()
                } else {
                    c.to_string()
                }
            });

        Self::Message { cmd, raw }
    }

    pub fn cmd(&self) -> Option<&str> {
        match self {
            Self::Message { cmd, .. } => cmd.as_deref(),
            _ => None,
        }
    }

    pub fn is_live_start(&self) -> bool {
        self.cmd() == Some("LIVE")
    }

    pub fn is_preparing(&self) -> bool {
        self.cmd() == Some("PREPARING")
    }

    pub fn as_room_change(&self) -> Option<RoomChangeEvent> {
        let Self::Message { cmd, raw } = self else {
            return None;
        };
        if cmd.as_deref() != Some("ROOM_CHANGE") {
            return None;
        }
        let data = raw.get("data")?;
        Some(RoomChangeEvent {
            title: data.get("title").and_then(Value::as_str).map(String::from),
            area_id: data.get("area_id").and_then(Value::as_i64),
            parent_area_id: data.get("parent_area_id").and_then(Value::as_i64),
            area_name: data
                .get("area_name")
                .and_then(Value::as_str)
                .map(String::from),
            parent_area_name: data
                .get("parent_area_name")
                .and_then(Value::as_str)
                .map(String::from),
        })
    }
}
