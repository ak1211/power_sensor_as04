//
// Data Acquisition
//
use bstr::ByteSlice;
use chrono::Utc;
use chrono_tz::Asia;
use clap::{CommandFactory, Parser};
use clap_help::Printer;
use cron::Schedule;
use power_sensor_as04::{Result, table::Status, *};
use sqlx::{self, sqlite::SqlitePool};
use std::{str::FromStr, time::Duration};
use tokio::{self, sync::oneshot, task};
use tracing_subscriber::FmtSubscriber;

/// 実行
async fn measureing(port_name: &str, sqlite3_db_file: &str, interval: u8) -> Result<()> {
    let schedule = Schedule::from_str(&format!("*/{} * * * * * *", interval)).unwrap();

    // シリアルポート送信/受信チャネルを開く
    let (tx_channel, mut rx_channel) = open_channel(port_name)?;

    // データーベースを開く
    let pool = SqlitePool::connect(sqlite3_db_file).await?;

    // メインスレッド
    for next in schedule.upcoming(Asia::Tokyo) {
        // 次回実行予定時刻まで待つ
        let duration = (next.to_utc() - Utc::now()).to_std().unwrap();
        tokio::time::sleep(duration).await;
        // 送信前に受信チャネルを空にする
        while let Ok(ignore_data_point) = rx_channel.try_recv() {
            // ここで受信したメッセージは無視する
            tracing::warn!(target:"RX", "{:?} is IGNORED", ignore_data_point.1);
        }
        // 送信メッセージ
        let command = b"\x0501000F1\x03\r".as_bstr().to_owned();
        // 送信記録を受け取るチャネル
        let (resp_tx, resp_rx) = oneshot::channel();
        // 「問い合わせ」送信
        if tx_channel.send((command, resp_tx)).await.is_err() {
            return Ok(()); // チャネルが閉じられている
        }
        // 実際に送信された結果を待つ
        let sent_data_point = task::block_in_place(move || resp_rx.blocking_recv().unwrap());
        // 受信
        tokio::select! {
            Some(received_data_point) = rx_channel.recv() => {
                // 「成功」通信記録をデータベースに挿入する
                commit_communication(&pool, sent_data_point, Some(received_data_point), Status::Success).await?;
            }
            _ = tokio::time::sleep(Duration::from_millis(1000 * interval as u64 - 100)) => {
                // 「タイムアウト」通信記録をデータベースに挿入する
                commit_communication(&pool, sent_data_point, None, Status::Timeout).await?;
                tracing::error!("TIMEOUT");
            }
        }
    }

    Ok(())
}

#[derive(Parser)]
#[command(name = "daq", version, about, disable_help_flag = true)]
struct Args {
    /// Print help
    #[arg(short, long)]
    help: bool,

    /// Serial port name
    #[arg(short, long)]
    port: Option<String>,

    /// Database file name
    #[arg(short, long, default_value_t = "power_usage.db".to_string())]
    db_file_name: String,

    /// send message interval (every seconds)
    #[arg(short, long, default_value_t = 5)]
    interval: u8,
}

fn print_help() -> () {
    let mut cmd = Args::command();
    let default_usage = cmd.render_usage();
    let ports: Vec<String> = serialport::available_ports()
        .unwrap_or_default()
        .into_iter()
        .map(|p| format!(" - {}", p.port_name))
        .collect();

    let usage = format!(
        "{default}\n\nAvailable Serial Ports:\n{ports}",
        default = default_usage,
        ports = if ports.is_empty() {
            " ***No serial ports found. Please connect a device.***".to_string()
        } else {
            ports.join("\n")
        }
    );

    Printer::new(Args::command())
        .without("author")
        .with("usage", &usage)
        .print_help();
}

#[tokio::main]
async fn main() -> Result<()> {
    let subscriber = FmtSubscriber::builder()
        .with_timer(tracing_subscriber::fmt::time::LocalTime::rfc_3339())
        .with_max_level(tracing::Level::INFO)
        .finish();

    tracing::subscriber::set_global_default(subscriber).unwrap();

    let args = Args::parse();

    if args.help {
        print_help();
    } else if let Some(port_name) = args.port {
        measureing(port_name.as_str(), &args.db_file_name, args.interval).await?;
    } else {
        print_help();
    }

    Ok(())
}
