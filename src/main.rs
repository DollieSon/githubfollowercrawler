use std::env;

use chrono::Utc;
use dotenvy::dotenv;
use mongodb::{Client, Collection, bson::doc};
use serde::{Deserialize, Serialize};

use crate::ExLib::model::{ConnectionUnit, ConnectionUser, ExpectedResponse, QueueItem};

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
    // get starting node (Assume its not in collection)
    let username = "DollieSon".to_string();
    let info = get_user(&username).await;
    let mut res = ConnectionUser{
        uid: info.id,
        username:info.login,
        followers:Vec::new(), // temp
        following:Vec::new(), // temp
        last_updated:Utc::now()
    };
    let follow = get_follow(&res.username).await;
    res.followers = follow.0.iter().map(|x|{
        ConnectionUnit{
            id:x.id
        }
    }).collect();
    res.following = follow.1.iter().map(|x|{
        ConnectionUnit{
            id:x.id
        }
    }).collect();
    insert_Connection(&client, &res).await;
    //check if they already exist in database
}


async fn insert_Connection(client:&Client,user:&ConnectionUser){
    let col:Collection<ConnectionUser> = client.database("github_linked_db").collection("Recorded");
    let res = col.insert_one(user).await.expect("Err, Shit");
}

async fn is_recorded(client:&Client,uid:&u32)->bool{
    let col:Collection<ConnectionUser> = client.database("github_linked_db").collection("Recorded");
    let res = col.find_one(doc! {
        "uid":uid
    }).await.unwrap();
    if let Some(_) = res{
        return true;
    }
    return false;
}

async fn  get_user(username:&String)->ExpectedResponse{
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
// followers , following
async fn get_follow(username:&String)->(Vec<QueueItem>,Vec<QueueItem>){
    let res = github_fetch("DollieSon".to_string(), "followers".to_string()).await;
    let followers:Vec<QueueItem> = res.iter().map(|x|{
        QueueItem{
            id: x.id,
            username: x.login.clone()
        }
    }).collect();

    let res = github_fetch("DollieSon".to_string(), "following".to_string()).await;
    let following:Vec<QueueItem> = res.iter().map(|x|{
        QueueItem{
            id: x.id,
            username: x.login.clone()
        }
    }).collect();


    return (followers,following);
}
// TO ADD: Pagination Handling
// Linker = "followers"/"following"
async fn github_fetch(username:String,linker:String)-> Vec<ExpectedResponse>{
    let client = reqwest::Client::builder()
    .timeout(std::time::Duration::from_secs(10))
    .build()
    .expect("error on building shit");
    let line = format!("https://api.github.com/users/{}/{}",username,linker);
    let resp = client
    .request(reqwest::Method::GET, line)
    .header("User-Agent", "DollieSon")
    .send().await
    .expect("Erorr on Sending");

    if !resp.status().is_success(){
        println!("response error");
    }
    let users: Vec<ExpectedResponse> = resp.json().await.unwrap();
    return users;
}