use std::env;

use dotenvy::dotenv;
use mongodb::{Client, Collection, bson::doc};
use serde::{Deserialize, Serialize};

use crate::ExLib::model::ExpectedResponse;

pub mod ExLib;

#[derive(Serialize,Deserialize,Debug)]
struct Person{
    name: String,
    age: i32,
    is_dead: bool
}

#[tokio::main]
async fn main() {
    // println!("Hello, world!");
    dotenv().ok();
    let mongo_uri = env::var("MONGO_URI").expect("MONGO URI NOT FOOUND");
    let client = mongodb::Client::with_uri_str(mongo_uri).await.unwrap();
    // for x in 0..10{
    //     let x= does_exist(&client,"Ray Anthony Dollison".to_string()).await;
    //     println!("{x}");
    // }
    get_user("DollieSon".to_string()).await;
}

async fn does_exist(client:&Client,Name:String)->bool{
    let col:Collection<Person> = client.database("github_linked_db").collection("sample");
    let res = col.find_one(doc! {
        "age":21
    }).await.unwrap();
    if let Some(_) = res{
        return true;
    }
    return false;
}

async fn  get_user(username:String)->ExpectedResponse{
    let client = reqwest::Client::builder()
    .timeout(std::time::Duration::from_secs(10))
    .build()
    .expect("error on building shit");
    let line = format!("https://api.github.com/users/{}",username);
    println!("{line}");
    let resp = client
    .request(reqwest::Method::GET, line)
    .header("User-Agent", "DollieSon")
    .send().await
    .expect("Erorr on Sending");

    if !resp.status().is_success(){
        println!("response error");
    }
    let users: ExpectedResponse = resp.json().await.unwrap();
    return users;
}