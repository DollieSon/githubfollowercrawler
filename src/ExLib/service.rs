use std::{collections::HashMap, env};

use chrono::Utc;
use dotenvy::dotenv;
use futures::future::join_all;
use mongodb::{Client, Collection, bson::{doc, to_document}, options::{FindOneAndDeleteOptions, UpdateOptions}};
use serde::{Deserialize, Serialize};

use crate::ExLib::{enums::ExLibStats, model::{ConnectionUnit, ConnectionUser, ExpectedResponse, QueueItem}};

pub struct ExLibService{
    pub database:String, //database name
    pub queue_cl:String, //to hold queue of requests
    pub record_cl:String, // to hold parsed 
    pub github_token:String, // personal token for auth
    pub db_client:Client, // mongo db client
    // statistics
    pub statistics:HashMap<ExLibStats,i32>
}

impl ExLibService{
    pub fn new(database:String,queue:String,record:String,token:String,client:Client) -> Self{
        return ExLibService { 
            database: database, 
            queue_cl: queue,
            record_cl: record, 
            github_token: token, 
            db_client: client, 
            statistics: HashMap::<ExLibStats,i32>::new() 
        };
    }
    pub async fn upsert_queue(&mut self, queue: Vec<QueueItem>){
        let col: Collection<QueueItem> = self.db_client.database(&self.database).collection(&self.queue_cl);
        let fut = queue.iter().map(|item| async {
            let filter = doc! {"id":item.id};
            let doc = to_document(item).expect("Erorr on serialization");
            let update = doc! {"$setOnInsert": doc};
            let opts = UpdateOptions::builder().upsert(true).build();
            col.update_one(filter,update).with_options(opts).await.unwrap()
        });
        let result = join_all(fut).await; // ??
        *self.statistics.entry(ExLibStats::USERS_UPSERTED).or_insert(0) += result.len() as i32;
    }
    
    pub async fn get_topQueue(&mut self)-> Result<Option<QueueItem>, mongodb::error::Error>{
        let col: Collection<QueueItem> = self.db_client
        .database(&self.database)
        .collection(&self.queue_cl);
        
        let options = FindOneAndDeleteOptions::builder()
        .sort(doc!{"_id": 1 })
        .build();

        let res = col.find_one_and_delete(doc! {})
        .with_options(options).await;

        *self.statistics.entry(ExLibStats::QUEUE_POPPED).or_insert(0) += 1;
        return res;
    }

    pub async fn insert_Connection(&mut self,user:&ConnectionUser){
        if(self.is_recorded(&user.uid).await){
            println!("{} is already recorded",user.username);
            return;
        }
        let col:Collection<ConnectionUser> = self.db_client
        .database(&self.database)
        .collection(&self.record_cl);

        *self.statistics.entry(ExLibStats::CONNECTION_MADE).or_insert(0) += 1;
        let res = col.insert_one(user).await.expect("Err, Shit");
    }
    
    pub async fn is_recorded(&mut self,uid:&u32)->bool{
        let col:Collection<ConnectionUser> = self.db_client
        .database(&self.database)
        .collection(&self.record_cl);
        let res = col.find_one(doc! {
            "uid":uid
        }).await.unwrap();
        if let Some(_) = res{
            return true;
        }
        return false;
    }

    pub async fn is_queued(&mut self,uid:&u32)->bool{
        let col:Collection<ConnectionUser> = self.db_client
        .database(&self.database)
        .collection(&self.queue_cl);
        let res = col.find_one(doc! {
            "uid":uid
        }).await.unwrap();
        if let Some(_) = res{
            return true;
        }
        return false;
    }

    pub async fn  get_user(&mut self,username:&String)->ExpectedResponse{
        let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .expect("error on building shit");
        let line = format!("https://api.github.com/users/{}",username);
        println!("{line}");

        let resp = client
        .request(reqwest::Method::GET, line)
        .header("User-Agent", "DollieSon")
        .bearer_auth(&self.github_token)
        .send().await
        .expect("Erorr on Sending");

        if !resp.status().is_success(){
            println!("response error");
        }
        let users: ExpectedResponse = resp.json().await.unwrap();
        *self.statistics.entry(ExLibStats::USER_FETCH).or_insert(0) += 1;
        return users;
    }
    // followers , following
    pub async fn get_follow(&mut self,username:&str)->(Vec<QueueItem>,Vec<QueueItem>){
        let res = self.github_fetch(username, "followers").await;
        let followers:Vec<QueueItem> = res.iter().map(|x|{
            QueueItem{
                id: x.id,
                username: x.login.clone(),
                utype: x.utype.clone()
            }
        }).collect();

        *self.statistics.entry(ExLibStats::FOLLOWER_FETCH).or_insert(0) += followers.len() as i32;
        let res = self.github_fetch(username, "following").await;
        let following:Vec<QueueItem> = res.iter().map(|x|{
            QueueItem{
                id: x.id,
                username: x.login.clone(),
                utype: x.utype.clone()
            }
        }).collect();

        *self.statistics.entry(ExLibStats::FOLLOWING_FETCH).or_insert(0) += following.len() as i32;
        return (followers,following);
    }
    // TO ADD: Pagination Handling
    // Linker = "followers"/"following"
    pub async fn github_fetch(&mut self,username:&str,linker:&str)-> Vec<ExpectedResponse>{
        let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .expect("error on building shit");

        let mut page = 1;
        let mut res = Vec::new();
        loop {

        let line = format!("https://api.github.com/users/{}/{}?per_page=100&page={}",username,linker,page);
        let resp = client
        .request(reqwest::Method::GET, line)
        .header("User-Agent", "DollieSon")
        .bearer_auth(&self.github_token)
        .send().await
        .expect("Erorr on Sending");

        if !resp.status().is_success(){
            println!("response error");
        }
        let users: Vec<ExpectedResponse> = resp.json().await.unwrap();
        let ulen = users.len();
        res = res.into_iter().chain(
            users.into_iter()
            .filter(|x| !x.utype.contains("Organization"))
        ).collect();
        if ulen < 100{
            break;
        }
        page+=1;
        if page >= 20 {
            println!("Yeah, this guy is too much");
            break;
        }
        }
        return res;
    }
}
