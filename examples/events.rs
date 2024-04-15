use futures_channel::mpsc;
use futures_util::{stream, FutureExt, StreamExt};
use tokio_postgres::{connect, AsyncMessage, NoTls};

// https://qiita.com/aoyagikouhei/items/87dcd3e6d10de78a53b2

pub struct Listener {
    config: String,
}

impl Listener {
    pub fn new(config: &str) -> Self {
        Self {
            config: config.to_owned(),
        }
    }

    pub async fn execute<F>(&self, f: F) -> anyhow::Result<()>
    where
        F: Fn(AsyncMessage),
    {
        let (client, mut connection) = connect(&self.config, NoTls).await?;
        let (tx2, mut rx2) = mpsc::unbounded::<tokio_postgres::Error>();

        let (tx, mut rx) = mpsc::unbounded();
        let stream = stream::poll_fn(move |cx| {
            connection.poll_message(cx).map_err(|e| {
                tx2.unbounded_send(e).unwrap();
                panic!()
            })
        });

        let connection = stream.forward(tx).map(|r| r.unwrap());
        tokio::spawn(connection);

        client.batch_execute("LISTEN test_notifications").await?;
        client.batch_execute("LISTEN AQ").await?;

        loop {
            if let Ok(Some(m)) = rx2.try_next() {
                println!("{}", m);
                break;
            }
            match rx.try_next() {
                Ok(m) => match m {
                    Some(m) => f(m),
                    None => {
                        println!("GOT MESSAGE None");
                        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                        continue;
                    }
                },
                Err(_err) => {
                    //println!("{:?}", err);
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                    continue;
                }
            }
        }

        Ok(())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // export DATABASE_URL=postgres://qapp:qapp@127.0.0.1:5432/qdb
    let pg_config = std::env::var("DATABASE_URL")?;
    // let pg_config = "postgres://qapp:qapp@127.0.0.1:5432/qdb"
    let listener = Listener::new(&pg_config);
    loop {
        let _ = listener
            .execute(|m| {
                println!("PG Message {:?}", m);
            })
            .await;
        println!("connection stop");
        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    }

    //Ok(())
}


// fn redis_connect() -> redis::Connection {
//     let redis_host_name = "localhost:6379";
//     let redis_password = "";

//     let redis_conn_url = format!("{}://:{}@{}", "redis", redis_password, redis_host_name);

//     let client = redis::Client::open(redis_conn_url)
//     .expect("Invalid connection URL");

//     match client.get_connection() {
//         Ok(connection) => connection,
//         Err(err) => {
//             eprintln!("Failed to connect to Redis: {}", err);
//             std::process::exit(1);
//         }
//     }
// }   
