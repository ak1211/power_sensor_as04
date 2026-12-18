//
// Data Acquisition
//
use bstr::BString;
use chrono_tz::Asia;
use clap::{CommandFactory, Parser};
use clap_help::Printer;
use crossbeam::{self, channel::Receiver, channel::RecvTimeoutError};
use power_sensor_as04::{
    DataPoint, Result,
    serialport_channel::{self, SerialPortRxD},
    table::{self, Status},
};
use sqlx::{self, sqlite::SqlitePool};
use std::time::Duration;
use tokio;
use tokio_cron_scheduler::{JobBuilder, JobScheduler};
use tracing::{error, warn};
use tracing_subscriber::FmtSubscriber;

/// 通信結果をデータベースに挿入する
async fn receive_command_response(
    pool: &SqlitePool,
    rx_serial: &SerialPortRxD,
    command_response: &Receiver<DataPoint<BString>>,
    timeout: Duration,
) -> Result<()> {
    // 受信チャネルを空にする
    rx_serial.try_iter().for_each(|value| {
        warn!(target:"RX", "{value:?} is IGNORED");
    });

    // 実際に送信されるまで待つ
    let sent_data_point = command_response.recv()?;

    // 受信
    match rx_serial.recv_timeout(timeout) {
        // 「成功」通信記録をデータベースに挿入する
        Ok(received_data_point) => {
            table::commit_communication(
                &pool,
                sent_data_point,
                Some(received_data_point),
                Status::Success,
            )
            .await?
        }
        // 「タイムアウト」通信記録をデータベースに挿入する
        Err(RecvTimeoutError::Timeout) => {
            table::commit_communication(&pool, sent_data_point, None, Status::Timeout).await?;
            error!(target:"RX", "TIMEOUT");
        }
        // チャネルが閉じられている
        Err(RecvTimeoutError::Disconnected) => {
            return Ok(());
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
    #[arg(short, long, default_value_t = 1)]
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
        // シリアル通信チャネル
        let (tx_serial, rx_serial) = serialport_channel::open_channel(&port_name)?;

        // 送信記録を受け取るチャネル
        let (tx_response, rx_response) = crossbeam::channel::bounded::<DataPoint<BString>>(0);

        // データーベースを開く
        let pool = SqlitePool::connect(&format!("sqlite://{}", args.db_file_name)).await?;

        // 受信タスク
        tokio::spawn(async move {
            loop {
                if let Err(err) = receive_command_response(
                    &pool,
                    &rx_serial,
                    &rx_response,
                    Duration::from_secs(args.timeout as u64),
                )
                .await
                {
                    error!("{err:?}");
                    break err;
                }
            }
        });

        let sched = JobScheduler::new().await?;

        // 定期コマンド発行
        let send_command_job = JobBuilder::new()
            .with_timezone(Asia::Tokyo)
            .with_cron_job_type()
            .with_schedule(&format!("*/{} * * * * *", args.interval))
            .unwrap()
            .with_run_async(Box::new(move |_uuid, _lock| {
                let tx_port = tx_serial.clone();
                let tx_response = tx_response.clone();
                Box::pin(async move {
                    // 「問い合わせ」送信
                    tx_port
                        .send((BString::from(b"\x0501000F1\x03\r"), tx_response))
                        .unwrap()
                })
            }))
            .build()?;

        sched.add(send_command_job).await?;

        // スケジューラ―起動
        sched.start().await?;

        tokio::signal::ctrl_c().await?;
    } else {
        print_help();
    }

    Ok(())
}
