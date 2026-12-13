//
// Data Acquisition
//
use bstr::ByteSlice;
use chrono_tz::Asia;
use clap::{CommandFactory, Parser};
use clap_help::Printer;
use power_sensor_as04::{
    Result,
    serialport_channel::{self, SerialPortRxD, SerialPortTxD},
    table,
    table::Status,
};
use sqlx::{self, sqlite::SqlitePool};
use std::{sync::Arc, time::Duration};
use tokio::{self, sync::oneshot, task};
use tokio_cron_scheduler::{Job, JobScheduler};
use tracing::{error, warn};
use tracing_subscriber::FmtSubscriber;

/// 実行
async fn measure(
    pool: &SqlitePool,
    tx_channel: &SerialPortTxD,
    rx_channel: &mut SerialPortRxD,
    timeout: Duration,
) -> Result<()> {
    // 送信前に受信チャネルを空にする
    while let Ok(ignore_data_point) = rx_channel.try_recv() {
        // ここで受信したメッセージは無視する
        warn!(target:"RX", "{:?} is IGNORED", ignore_data_point.1);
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
            table::commit_communication(&pool, sent_data_point, Some(received_data_point), Status::Success).await?;
        }

        _ = tokio::time::sleep(timeout) => {
            // 「タイムアウト」通信記録をデータベースに挿入する
            table::commit_communication(&pool, sent_data_point, None, Status::Timeout).await?;
            error!("TIMEOUT");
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

    /// timeout seconds
    #[arg(short, long, default_value_t = 2)]
    timeout: u8,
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
        .finish();

    tracing::subscriber::set_global_default(subscriber).unwrap();

    let args = Args::parse();

    if args.help {
        print_help();
    } else if let Some(port_name) = args.port {
        // データーベースを開く
        let pool = SqlitePool::connect(&format!("sqlite://{}", args.db_file_name)).await?;

        let (tx_channel, rx_channel) = {
            let (tx, rx) = serialport_channel::open_channel(&port_name)?;
            (tx, Arc::new(tokio::sync::Mutex::new(rx)))
        };

        let sched = JobScheduler::new().await?;

        sched
            .add(Job::new_async_tz(
                &format!("*/{} * * * * *", args.interval),
                Asia::Tokyo,
                move |_uuid, _lock| {
                    let pool = pool.clone();
                    let tx_channel = tx_channel.clone();
                    let rx_channel = rx_channel.clone();
                    Box::pin(async move {
                        let tx_channel = tx_channel.clone();
                        let mut rx_channel = rx_channel.lock().await;
                        if let Err(e) = measure(
                            &pool,
                            &tx_channel,
                            &mut rx_channel,
                            Duration::from_secs(args.timeout as u64),
                        )
                        .await
                        {
                            error!("measure failed: {e:?}");
                        }
                    })
                },
            )?)
            .await?;

        sched.start().await?;

        tokio::signal::ctrl_c().await?;
    } else {
        print_help();
    }

    Ok(())
}
