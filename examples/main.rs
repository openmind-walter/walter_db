
extern crate walter_db;
use tokio_postgres::NoTls;
use walter_db::query_and_serializev2;
use serde_json::json;
use deadpool_postgres::{Manager, Pool};
use serde_json::Value;
use std::collections::HashMap;
use serde_json::to_string_pretty;

fn convert_json_to_hashmap(value: &Value) -> HashMap<String, String> {
    let mut result = HashMap::new();

    if let Some(obj) = value.as_object() {
        for (key, val) in obj {
            let str_value = match val {
                Value::Number(n) => n.to_string(),
                Value::String(s) => s.clone(),
                _ => val.to_string(),
            };
            result.insert(key.clone(), str_value);
        }
    }

    result
}

#[tokio::main]
async fn main() {
    // Configure the deadpool-postgres manager
    let database_url = "postgres://postgres:postgres@localhost:5555/postgres";
    let manager = Manager::new(database_url.parse().expect("Invalid database connection url"), NoTls);
    // Use Pool::builder().build() to create the pool
    let pool = Pool::builder(manager)
        .max_size(15)
        .build()
        // .connection_timeout(Duration::from_secs(5))
        .expect("Failed to create pool");

    // Replace the SQL statement with your own
    let stmt = "SELECT id::varchar, name FROM test";

    match query_and_serializev2(&pool, stmt).await {
        Ok(result) => {
            let wrapped_json = json!({
                "status": "ok",
                "result": result,
            });        
            println!("{}", wrapped_json);
        }
        Err(err) => {
            format!("{}",json!({"status":"error", "error":err.to_string()}));
        }
        //eprintln!("Error: {:?}", err),
    }
}
