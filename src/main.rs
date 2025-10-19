use std::{env, slice::GetDisjointMutError};

use chrono::Utc;
use dotenvy::dotenv;
use futures::future::join_all;
use mongodb::{Client, Collection, bson::{doc, to_document}, options::{FindOneAndDeleteOptions, UpdateOptions}};
use serde::{Deserialize, Serialize};
use tokio::time::sleep;
use std::time::Duration;
use crate::ExLib::model::{ConnectionUnit, ConnectionUser, ExpectedResponse, QueueItem};

pub mod ExLib;
use ExLib::helper::*;

const DATABASE:&str = "github_linked_db";
const CLC_QUEUE:&str = "Queue";
const CLC_MAIN:&str = "Recorded";

#[derive(Serialize,Deserialize,Debug)]
struct Person{
    name: String,
    age: i32,
    is_dead: bool
}

#[tokio::main]
async fn main() {
    // // println!("Hello, world!");
    // dotenv().ok();
    // let mongo_uri = env::var("MONGO_URI").expect("MONGO URI NOT FOOUND");
    // let token = env::var("TOKEN").expect("TOKEN NOT FOOUND");
    // let client = mongodb::Client::with_uri_str(mongo_uri).await.unwrap();
    // // get starting node (Assume its not in collection)
    // let mut loops = 0;
    // let username = "DollieSon".to_string();
    // let thing = get_user(&username,&token).await;
    // let mut info:QueueItem = QueueItem { id: thing.id, username: thing.login,utype:"User".to_string() };
    // loop {
    //     println!("Getting Account Info : {}",info.username);
    //     let mut res = ConnectionUser{
    //         uid: info.id,
    //         username:info.username.clone(),
    //         followers:Vec::new(), // temp
    //         following:Vec::new(), // temp
    //         last_updated:Utc::now(),
    //         utype:info.utype.clone()
    //     };   
    //     println!("Getting Acc Followers/ing");
    //     let follow = get_follow(&res.username,&token).await;
    //     res.followers = follow.0.iter().map(|x|{
    //         ConnectionUnit{
    //             id:x.id
    //         }
    //     }).collect();
    //     res.following = follow.1.iter().map(|x|{
    //         ConnectionUnit{
    //             id:x.id
    //         }
    //     }).collect();
    //     println!("Parsed Github API");
    //     insert_Connection(&client, &res).await;
    //     println!("Sending Followers/ing");
    //     //check if they already exist in database
    //     upsert_queue(&client, follow.0).await;
    //     upsert_queue(&client, follow.1).await;
    //     let topmost = get_topQueue(&client).await;
    //     if let Ok(x) = topmost{
    //         let something = x.unwrap();
    //         println!("topmost :{}",something.username);
    //         info = something;
    //     } else if let Err(e) = topmost {
    //         println!("Queue is empty / {}",e.to_string());
    //         break;
    //     }
    //     if loops%3 == 0 {
    //         println!("Waiting for a moment...");
    //         sleep(Duration::from_secs(3)).await;
    //     }
    //     loops +=1;
    //     if loops >= 100 {
    //         break;
    //     }
    // }
}