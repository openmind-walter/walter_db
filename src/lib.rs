use chrono::{DateTime, NaiveDateTime, Utc};
use deadpool_postgres::{GenericClient, Pool};
use rust_decimal::Decimal;
use serde_json::{json, Map, Value};
use std::result::Result;
use tokio_postgres::Row;
async fn convert_rows_to_json(rows: Vec<Row>) -> Vec<Value> {
    let mut results = Vec::new();

    for row in rows {
        let mut json_row = Map::new();

        for column in row.columns() {
            let column_name = column.name();
            let value: Value = match column.type_().name() {
                "int2" => json!(row.get::<_, Option<i16>>(column_name).unwrap_or_default()),
                "int4" => json!(row.get::<_, Option<i32>>(column_name).unwrap_or_default()),
                "int8" => json!(row.get::<_, Option<i64>>(column_name).unwrap_or_default()),
                "float4" => json!(row.get::<_, Option<f32>>(column_name).unwrap_or_default()),
                "numeric" => json!(row
                    .get::<_, Option<Decimal>>(column_name)
                    .unwrap_or_default()),
                "float8" => json!(row.get::<_, Option<f64>>(column_name).unwrap_or_default()),
                "text" | "varchar" => {
                    json!(row.get::<_, Option<&str>>(&column_name).unwrap_or_default())
                }
                "bool" => json!(row.get::<_, Option<bool>>(column_name).unwrap_or_default()),
                "json" | "jsonb" => {
                    json!(row.get::<_, Option<Value>>(column_name).unwrap_or_default())
                }
                "timestamp" => {
                    let ts: Option<NaiveDateTime> = row.get(column_name);
                    json!(ts
                        .map(|t| t.format("%Y-%m-%dT%H:%M:%S").to_string())
                        .unwrap_or_default())
                }
                "timestamptz" => {
                    let ts: Option<DateTime<Utc>> = row.get(column_name);
                    json!(ts.map(|t| t.to_rfc3339()).unwrap_or_default())
                }
                _ => {
                    println!(
                        "using default for datatype {}:{} {}",
                        column_name,
                        column.type_(),
                        column.type_().name()
                    );
                    json!(row
                        .get::<_, Option<String>>(column_name)
                        .unwrap_or_default())
                }
            };

            // let value: Value = match column.type_().name() {
            //     "int4" => json!(row.get::<_, i32>(column_name)),
            //     "int8" => json!(row.get::<_, i64>(column_name)),
            //     "float4" => json!(row.get::<_, f32>(column_name)),
            //     "numeric" => json!(row.get::<_, Decimal>(column_name)),
            //     "float8" => json!(row.get::<_, f64>(column_name)),
            //     "text" | "varchar" => json!(row.get::<_, &str>(column_name)),
            //     "bool" => json!(row.get::<_, bool>(column_name)),
            //     "json" | "jsonb" => json!(row.get::<_, Value>(column_name)),
            //     "timestamp" => {
            //         let ts: NaiveDateTime = row.get(column_name);
            //         json!(ts.format("%Y-%m-%dT%H:%M:%S").to_string())
            //     }
            //     "timestamptz" => {
            //         let ts: DateTime<Utc> = row.get(column_name);
            //         json!(ts.to_rfc3339())
            //     }
            //     _ => {
            //         println!(
            //             "using default for datatype {}:{}",
            //             column_name,
            //             column.type_().name()
            //         );
            //         json!(row.get::<_, Option<&str>>(column_name).unwrap_or_default())
            //     }
            // };

            json_row.insert(column_name.to_string().to_ascii_uppercase(), value);
        }

        results.push(json!(json_row));
    }

    results
}

pub async fn query_and_serializev2(
    pool: &Pool,
    stmt: &str,
) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    let client = match pool.get().await {
        Ok(client) => client,
        Err(err) => {
            // tracing::error!("SQL> {:?}", stmt) ;
            tracing::error!("Error> {:?}", err);
            std::process::exit(1);
            // return Err(Box::new(err)) // Convert the error to a trait object
        }
    };
    tracing::info!("SQL> {:?}", stmt);
    // if stmt.to_lowercase().starts_with("insert")
    //     || stmt.to_lowercase().starts_with("update")
    //     || stmt.to_lowercase().starts_with("delete")
    // {
    let rows = client.query(stmt, &[]).await?;
    // return Ok(vec![serde_json::json!(row)]);
    return Ok(convert_rows_to_json(rows).await);
    // }
    // let query = format!("SELECT json_agg(s) FROM ({}) s", stmt);
    // let rows = client.query(stmt, &[]).await?;
    // drop(client);
    // if let Some(row) = rows.get(0) {
    //     tracing::info!("Row<< {:?}", row);
    //     let json_agg_option: Option<Json<Value>> = row.get("json_agg");
    //     match json_agg_option {
    //         Some(json_agg) => {
    //             let transformed_vec: Vec<Value> = match json_agg.0 {
    //                 Value::Array(vec_values) => vec_values
    //                     .into_iter()
    //                     .map(|value| match value {
    //                         Value::Object(obj) => Value::Object(convert_keys_to_uppercase(obj)),
    //                         _ => value,
    //                     })
    //                     .collect(),
    //                 _ => {
    //                     tracing::error!("Unexpected non-array type for json_agg");
    //                     return Ok(Vec::new()); // or handle the error accordingly
    //                 }
    //             };

    //             tracing::info!("<< {:?}", transformed_vec);
    //             return Ok(transformed_vec);
    //         }
    //         None => {
    //             // let mut json_array = Vec::new();
    //             // for (column_name, value) in row.columns().iter().zip() {
    //             //     let column_name_str = column_name.name();
    //             //     let value_json = serde_json::to_value(value).unwrap_or(Value::Null);
    //             //     json_array.push(json!({
    //             //         column_name_str: value_json,
    //             //     }));
    //             // }
    //             // let json_array_value = serde_json::to_value(json_array).unwrap_or(Value::Null);
    //             // tracing::info!("json_array: {:?}", json_array_value);
    //             // tracing::info!("json_agg is NULL");
    //             return Ok(Vec::new());
    //         }
    //     }
    //     // if let Value::Array(items) = json_agg {
    //     //     let vec_values: Vec<Value> = items;
    //     //        // Convert the object keys to uppercase for each object in the Vec<Value>
    //     //     let transformed_vec: Vec<Value> = vec_values
    //     //     .into_iter()
    //     //     .map(|value| match value {
    //     //         Value::Object(obj) => Value::Object(convert_keys_to_uppercase(obj)),
    //     //         _ => value,
    //     //     })
    //     //     .collect();
    //     //     tracing::info!("<< {:?}", transformed_vec) ;
    //     //     return Ok(transformed_vec) ;
    //     // } else {
    //     //     tracing::error!("Row<< {:?}", json_agg) ;
    //     // }
    // }
    // Ok(Vec::new())
}

// fn convert_keys_to_uppercase(obj: Map<String, Value>) -> Map<String, Value> {
//     obj.into_iter()
//         .map(|(key, value)| (key.to_ascii_uppercase(), value))
//         .collect()
// }
