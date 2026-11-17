# power_sensor_as04
電力センサー(JH-AS04)のRS485通信で(それが何なのかわからない)データをデーターベースに格納する。

## 準備
1. 電力センサーのA線, B線をUSB-RS485通信アダプタに接続する。
2. WindowsでCOMポート番号を調べる。

## SQLite3データーベースを準備する(最初だけ)
\> sqlx database create --database-url "sqlite:./power_usage.db"  
\> sqlx migrate run --database-url sqlite:./power_usage.db  
Applied 20261108013036/migrate create communication table (2.483ms)  
Applied 20261108013230/migrate create message table (2.4778ms)  
                                                              
## 実行
\> cargo run --bin daq -- --port COM3

変化するがよくわからないデーターが得られる。
