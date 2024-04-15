use deadpool_postgres::Pool;
use serde_json::{Value, Map};
//use serde_json::{Value, to_value, Map};
use std::result::Result;
// use tokio_postgres::types::{Type};
// use std::str::FromStr;
// use std::fmt;
// use serde_json::json;
// use std::collections::HashMap;
// use tracing::Level;
// use tokio_postgres::Row;
// use std::error::Error;

use tokio_postgres::types::Json;

pub async fn query_and_serializev2(pool: &Pool, stmt: &str) -> Result<Vec<Value>, Box<dyn std::error::Error>> {

    let mut query = format!("SELECT json_agg(s) FROM ({}) s", stmt);
    if stmt.to_lowercase().starts_with("insert") || 
       stmt.to_lowercase().starts_with("update") || 
       stmt.to_lowercase().starts_with("delete") {
       query = stmt.to_owned()
    }
    let client = match pool.get().await {
        Ok(client) => client,
        Err(err) => { 
            // tracing::error!("SQL> {:?}", stmt) ;
            tracing::error!("Error> {:?}", err) ;
            std::process::exit(1);
            // return Err(Box::new(err)) // Convert the error to a trait object    
        },
    };
    tracing::info!("SQL> {:?}", stmt) ;
    let rows = client.query(&query, &[]).await?;
    drop(client);
    if let Some(row) = rows.get(0) {
        tracing::info!("Row<< {:?}", row) ;
        let json_agg_option: Option<Json<Value>> = row.get("json_agg");
        match json_agg_option {
            Some(json_agg) => {
                let transformed_vec: Vec<Value> = match json_agg.0 {
                    Value::Array(vec_values) => {
                        vec_values
                            .into_iter()
                            .map(|value| match value {
                                Value::Object(obj) => Value::Object(convert_keys_to_uppercase(obj)),
                                _ => value,
                            })
                            .collect()
                    }
                    _ => {
                        tracing::error!("Unexpected non-array type for json_agg");
                        return Ok(Vec::new()); // or handle the error accordingly
                    }
                };
        
                tracing::info!("<< {:?}", transformed_vec);
                return Ok(transformed_vec);
            }
            None => {
                tracing::info!("json_agg is NULL");
                return Ok(Vec::new());
            }
        }
        // if let Value::Array(items) = json_agg {
        //     let vec_values: Vec<Value> = items;
        //        // Convert the object keys to uppercase for each object in the Vec<Value>
        //     let transformed_vec: Vec<Value> = vec_values
        //     .into_iter()
        //     .map(|value| match value {
        //         Value::Object(obj) => Value::Object(convert_keys_to_uppercase(obj)),
        //         _ => value,
        //     })
        //     .collect();
        //     tracing::info!("<< {:?}", transformed_vec) ;
        //     return Ok(transformed_vec) ;
        // } else {
        //     tracing::error!("Row<< {:?}", json_agg) ;
        // }
    }
    Ok(Vec::new())
}

fn convert_keys_to_uppercase(obj: Map<String, Value>) -> Map<String, Value> {
    obj.into_iter()
        .map(|(key, value)| (key.to_ascii_uppercase(), value))
        .collect()
}
/* Original Version - Not used as don't know how to convert NUMERIC datatype  */
/*
fn convert_json_agg_to_json(row: &Row, column_name: &str) -> Value {
    match row.try_get::<_, Option<String>>(column_name) {
        Ok(Some(json_agg_string)) => {
            // Parse the JSON string into a serde_json::Value
            match serde_json::from_str(&json_agg_string) {
                Ok(json_value) => json_value,
                Err(_) => Value::Null, // Handle the case where parsing fails
            }
        }
        _ => Value::Null, // Handle the case where the column is NULL or not found
    }
}

pub async fn query_and_serializev3(pool: &Pool, stmt: &str) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    // Acquire a connection from the pool
    let client = match pool.get().await {
        Ok(client) => client,
        Err(err) => { 
            tracing::error!("DB Error> {:?}", err) ;
            return Err(Box::new(err)) // Convert the error to a trait object
        },
    };

    tracing::info!("SQL> {:?}", stmt) ;

    // Execute the query
    let rows = client.query(stmt, &[]).await?;

    // Release the connection immediately
    drop(client);

    // Use tokio::task::spawn_blocking for the blocking part
    let result = tokio::task::spawn_blocking(move || {
        rows.iter()
            .map(|row| {
                let mut row_map = serde_json::Map::new();
                for (_, column) in row.columns().iter().enumerate() {
                    let column_name = column.name();
                    // let column_value = convert_row_value_to_json(&row, column_name);
                    // let column_value: Value = to_value::reflective_get(row, i) ;
                    // let column_value = to_value::<Option<String>>(row.get(column_name)).unwrap();
                    let column_value: Value = match column.type_() {
                        &Type::BOOL => to_value::<Option<bool>>(row.get(column_name)).unwrap(),
                        &Type::INT4 => to_value::<Option<i32>>(row.get(column_name)).unwrap(),
                        &Type::TEXT | &Type::VARCHAR | &Type::BPCHAR => to_value::<Option<String>>(row.get(column_name)).unwrap(),
                        &Type::UUID => to_value::<Option<uuid::Uuid>>(row.get(column_name)).unwrap(),
                        //  => to_value::<Option<String>>(row.get(column_name)).unwrap(),
                        _ => {
                            tracing::error!("Unhandled Column Type [{:?}] Col Name [{:?}]", column.type_(), column_name);
                            if column.type_().to_string() == "Name" {
                                to_value::<Option<String>>(row.get(column_name)).unwrap()
                            } 
                            // else if column.type_().to_string() == "Numeric" {
                            //     let numeric_value: Option<MyBigDecimal> = row.get(column_name);
                            //     let s = match numeric_value {
                            //         Some(numeric) => Value::String(numeric.to_string()),
                            //         None => Value::Null,
                            //     };
                                // s
                                // to_value::<Option<BigDecimal>>(row.get(column_name)).unwrap()
                                // let numeric_value: Option<BigDecimal> = row.get(column_name).unwrap_or(Value:null);
                                // match numeric_value {
                                //     Some(numeric) => Value::String(numeric.to_string()),
                                //     None => Value::Null,
                                // }
                            // }
                            else {
                                to_value::<Option<String>>(row.get(column_name)).unwrap()
                            }
                            //     // Provide a default value or handle the case where the condition is not true
                            //     tracing::error!("Unhandled Column Type {:?}: Col Name {:?}", column.type_(), column_name);
                            //     Value::Null
                            // };
                            // column_value
                            // if column.type_().to_string() == "Name" {
                            //     to_value::<Option<String>>(row.get(column_name)).unwrap()
                            // };
                            // Value::Null
                        }
                    };
                    row_map.insert(column_name.to_string().to_uppercase(), column_value);
                }
                Value::Object(row_map)
            })
            .collect::<Vec<Value>>()
    })
    .await?;
    
    tracing::info!("<< {:?}", result) ;
    Ok(result)
}
// */