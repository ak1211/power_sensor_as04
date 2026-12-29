//
//
//
use crate::*;

use bstr::{BString, ByteSlice};
use chrono::Local;
use serialport::{DataBits, Parity, SerialPort, StopBits};

use std::{
    io::{self, Read, Write},
    time::Duration,
};

use tokio::{
    sync::{
        mpsc::{self, Receiver, Sender},
        oneshot,
    },
    task,
};

use tracing::{debug, error, info, warn};

const BAUD_RATE: u32 = 9600;
const SERIAL_TIMEOUT: Duration = Duration::from_millis(1000);

const CHANNEL_CAPACITY: usize = 10;
const MAX_FRAME_SIZE: usize = 1024;

const FRAME_DELIMITER: u8 = b'\r';

pub type TxDataResponder = oneshot::Sender<DataPoint<BString>>;

pub type SerialPortTxD = Sender<(BString, TxDataResponder)>;

pub type SerialPortRxD = Receiver<DataPoint<BString>>;

pub type SerialPortChannel = (SerialPortTxD, SerialPortRxD);

/// シリアルポートを開き、送受信チャネルを生成する
pub fn open_channel(port_name: &str) -> Result<SerialPortChannel> {
    let (reader, writer) = open_serialport(port_name)?;

    let tx_channel = spawn_tx_task(writer);
    let rx_channel = spawn_rx_task(reader);

    Ok((tx_channel, rx_channel))
}

/// 送信タスクを生成する
fn spawn_tx_task(mut writer: Box<dyn SerialPort>) -> SerialPortTxD {
    let (sender, mut receiver) = mpsc::channel::<(BString, TxDataResponder)>(CHANNEL_CAPACITY);

    task::spawn_blocking(move || {
        info!("TXタスク開始");

        let result = run_tx(&mut writer, &mut receiver);

        match result {
            Ok(()) => info!("TXタスク終了"),
            Err(e) => error!("TXタスク異常終了: {e:?}"),
        }
    });

    sender
}

/// 送信処理
fn run_tx(
    writer: &mut Box<dyn SerialPort>,
    receiver: &mut Receiver<(BString, TxDataResponder)>,
) -> Result<()> {
    while let Some((message, responder)) = receiver.blocking_recv() {
        debug!(target: "TX", "送信要求");

        writer.write_all(message.as_bstr())?;

        let data_point = (Local::now(), message);

        info!(target: "TX", "{:?}", data_point.1);

        // 呼び出し側が既に終了していても送信処理は継続
        if responder.send(data_point).is_err() {
            warn!(target: "TX", "送信完了通知の受信側が閉じられています");
        }
    }

    Ok(())
}

/// 受信タスクを生成する
fn spawn_rx_task(mut reader: Box<dyn SerialPort>) -> SerialPortRxD {
    let (sender, receiver) = mpsc::channel::<DataPoint<BString>>(CHANNEL_CAPACITY);

    task::spawn_blocking(move || {
        info!("RXタスク開始");

        let result = run_rx(&mut reader, &sender);

        match result {
            Ok(()) => info!("RXタスク終了"),
            Err(e) => error!("RXタスク異常終了: {e:?}"),
        }
    });

    receiver
}

/// 受信処理
fn run_rx(reader: &mut Box<dyn SerialPort>, sender: &Sender<DataPoint<BString>>) -> Result<()> {
    let mut read_buffer = [0u8; 256];
    let mut frame = Vec::<u8>::with_capacity(128);

    loop {
        // Receiverがすべて破棄されたら終了
        if sender.is_closed() {
            break;
        }

        match reader.read(&mut read_buffer) {
            Ok(0) => {
                // データなし
                std::thread::sleep(Duration::from_millis(10));
            }

            Ok(n) => {
                for &byte in &read_buffer[..n] {
                    if byte == FRAME_DELIMITER {
                        frame.push(byte);

                        let data_point: DataPoint<BString> =
                            (Local::now(), frame.as_bstr().to_owned());

                        info!(target: "RX", "{:?}", data_point.1);

                        if sender.blocking_send(data_point).is_err() {
                            return Ok(());
                        }

                        frame.clear();
                    } else if frame.len() < MAX_FRAME_SIZE {
                        frame.push(byte);
                    } else {
                        warn!(
                            target: "RX",
                            "受信フレームが最大サイズを超えました"
                        );

                        frame.clear();
                    }
                }
            }

            Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                // 部分受信データを保持したまま再試行
                continue;
            }

            Err(e) => {
                return Err(Error::SerialPort(e.into()));
            }
        }
    }

    Ok(())
}

/// シリアルポートを開く
fn open_serialport(port_name: &str) -> Result<(Box<dyn SerialPort>, Box<dyn SerialPort>)> {
    let port = serialport::new(port_name, BAUD_RATE)
        .data_bits(DataBits::Eight)
        .parity(Parity::None)
        .stop_bits(StopBits::One)
        .timeout(SERIAL_TIMEOUT)
        .open()?;

    let reader = port.try_clone()?;

    Ok((reader, port))
}
