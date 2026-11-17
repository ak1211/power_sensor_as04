//
// database table
//
use crate::DataPoint;
use bstr::{BString, ByteSlice};
use chrono::{DateTime, Local};
use sqlx::{self, Result, sqlite::SqlitePool};

#[derive(Debug, Clone, PartialEq, Eq, sqlx::Type)]
#[sqlx(rename_all = "UPPERCASE")]
pub enum Direction {
    Tx,
    Rx,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::Type)]
#[sqlx(rename_all = "UPPERCASE")]
pub enum Status {
    Success,
    Timeout,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::Type, sqlx::FromRow)]
pub struct Communication {
    pub started_at: DateTime<Local>,
    pub finished_at: Option<DateTime<Local>>,
    pub status: Status,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::Type, sqlx::FromRow)]
pub struct Message {
    pub communication_id: i64,
    pub direction: Direction,
    pub occurred_at: DateTime<Local>,
    pub message: BString,
}

/// 通信記録をテーブルに挿入する
pub async fn insert_communication(pool: &SqlitePool, comm: &Communication) -> Result<i64> {
    // communicationテーブルに挿入する
    let result = sqlx::query!(
        "INSERT INTO communication (started_at, finished_at, status) VALUES (?1, ?2, ?3)",
        comm.started_at,
        comm.finished_at,
        comm.status,
    )
    .execute(pool)
    .await?;

    Ok(result.last_insert_rowid())
}

/// 送受信メッセージをテーブルに挿入する
pub async fn insert_message(pool: &SqlitePool, msg: &Message) -> Result<i64> {
    let message = msg.message.escape_bytes().to_string();
    let result= sqlx::query!(
            "INSERT INTO message (communication_id, direction, occurred_at, message) VALUES (?1, ?2, ?3, ?4)",
            msg.communication_id,
            msg.direction,
            msg.occurred_at,
            message,
        ).execute(pool).await?;

    Ok(result.last_insert_rowid())
}

/// 通信記録をデーターベースに挿入する
pub async fn commit_communication(
    pool: &SqlitePool,
    sent_message: DataPoint<BString>,
    received_message: Option<(DateTime<Local>, BString)>,
    status: Status,
) -> Result<()> {
    // 通信記録をテーブルに挿入する
    let communication = Communication {
        started_at: sent_message.0,
        finished_at: received_message.as_ref().map(|x| x.0),
        status: status,
    };
    let row_id = insert_communication(&pool, &communication).await?;

    // 送信メッセージをテーブルに挿入する
    let message = Message {
        communication_id: row_id,
        direction: Direction::Tx,
        occurred_at: sent_message.0,
        message: sent_message.1,
    };
    insert_message(&pool, &message).await?;

    // 受信メッセージをテーブルに挿入する
    if let Some(received) = received_message {
        let message = Message {
            communication_id: row_id,
            direction: Direction::Rx,
            occurred_at: received.0,
            message: received.1,
        };
        insert_message(&pool, &message).await?;
    }

    Ok(())
}
