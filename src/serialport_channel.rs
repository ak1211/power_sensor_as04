//
//
//
use crate::*;
use bstr::{BString, ByteSlice};
use chrono::Local;
use serialport::{DataBits, Parity, SerialPort, StopBits};
use std::io::{self, BufRead, BufReader};
use std::time::Duration;
use tokio::{
    self,
    sync::mpsc::{self, Receiver, Sender},
    sync::oneshot,
    task,
};

// 結果を受け取るチャネル
pub type TxDataResponder = oneshot::Sender<DataPoint<BString>>;

pub type SerialPortTxD = Sender<(BString, TxDataResponder)>;
pub type SerialPortRxD = Receiver<DataPoint<BString>>;
pub type SerialPortChannel = (SerialPortTxD, SerialPortRxD);

/// シリアルポート送信/受信チャネル
pub fn open_channel(port_name: &str) -> Result<SerialPortChannel> {
    // シリアルポートを開く
    let (mut reader, mut writer) = open_serialport(port_name)?;

    // センサーへ送信するチャネル
    let tx_channel = {
        let (sender, mut receiver) = mpsc::channel::<(BString, TxDataResponder)>(10);
        // センサーに送信するスレッド
        task::spawn(async move {
            while let Some((message, responder)) = receiver.recv().await {
                tracing::info!(target:"TX", "{:?}", message);
                writer.write_all(message.as_bstr())?;
                // 送信記録を返却する
                let data_point = (Local::now(), message);
                let _ = responder.send(data_point);
            }
            Ok::<(), Error>(()) // チャネルが閉じられている
        });
        sender
    };

    // センサーからの受信チャネル
    let rx_channel = {
        let (sender, receiver) = mpsc::channel(10);
        // センサーから受信するスレッド
        task::spawn(async move {
            let mut buf = Vec::with_capacity(100);
            loop {
                buf.clear();
                match reader.read_until(b'\r', &mut buf) {
                    Ok(n) => {
                        let dp: DataPoint<BString> = (Local::now(), buf[0..n].as_bstr().to_owned());
                        tracing::info!(target:"RX", "{:?}", dp.1);
                        if sender.send(dp).await.is_err() {
                            break Ok(()); // チャネルが閉じられている
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::TimedOut => {} // タイムアウトエラーは無視する
                    Err(e) => break Err::<(), Error>(Error::SerialPort(e.into())),
                }
            }
        });
        receiver
    };

    Ok((tx_channel, rx_channel))
}

/// シリアルポートを開く
fn open_serialport(
    port_name: &str,
) -> Result<(BufReader<Box<dyn SerialPort>>, Box<dyn SerialPort>)> {
    let port = serialport::new(port_name, 9600)
        .stop_bits(StopBits::One)
        .data_bits(DataBits::Eight)
        .parity(Parity::None)
        .timeout(Duration::from_millis(1000))
        .open()?;

    let cloned = port.try_clone()?;

    Ok((BufReader::new(cloned), port))
}
