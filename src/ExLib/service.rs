use std::{collections::{HashMap, HashSet}, env, hash::Hash, sync::Arc, thread};

use chrono::Utc;
use dotenvy::dotenv;
use futures::{SinkExt, StreamExt, TryStreamExt, future::join_all, io::Cursor, lock::{Mutex, MutexGuard}, stream};
use mongodb::{Client, Collection, bson::{doc, to_document}, options::{FindOneAndDeleteOptions, UpdateOptions, ValidationLevel}};
use serde::{Deserialize, Serialize};

use crate::ExLib::{enums::ExLibStats, model::{ConnectionUnit, ConnectionUser, ExpectedResponse, QueueItem}};

pub struct ExLibService{
    pub database:String, //database name
    pub queue_cl:String, //to hold queue of requests
    pub record_cl:String, // to hold parsed 
    pub github_token:String, // personal token for auth
    pub db_client:Client, // mongo db client
    pub github_client: reqwest::Client,
    // statistics
    pub statistics:HashMap<ExLibStats,i32>,
    pub record_ref: Arc<Mutex<HashSet<u32>>>,
    pub queue_ref: Arc<Mutex<HashSet<u32>>>
}

impl ExLibService{
    pub async fn new(
        database:String,
        queue:String,
        record:String,
        token:String,
        client_uri:String,
        record_ref: Arc<Mutex<HashSet<u32>>>,
        queue_ref: Arc<Mutex<HashSet<u32>>>
    ) -> Self{
        let github_client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .pool_max_idle_per_host(10)
        .pool_idle_timeout(std::time::Duration::from_secs(90))
        .build()
        .expect("error on building shit");

        let res = ExLibService { 
            database: database, 
            queue_cl: queue,
            record_cl: record, 
            github_token: token, 
            github_client:github_client,
            db_client: mongodb::Client::with_uri_str(client_uri.as_str()).await.unwrap(),
            statistics: HashMap::<ExLibStats,i32>::new(),
            record_ref:Arc::clone(&record_ref),
            queue_ref:Arc::clone(&queue_ref)
        };

        return res;
    }
    pub async fn upsert_queue(&mut self, queue: Vec<QueueItem>){
        if queue.is_empty(){return;}
        // 
        let mut final_vec:Vec<QueueItem> = Vec::new();
        let queue_guard = self.queue_ref.lock().await;
        let record_guard = self.record_ref.lock().await;
        for item in queue{
            if queue_guard.contains(&item.id) == false && record_guard.contains(&item.id){ // if not in queue and record
                final_vec.push(item);
            }
        }
        let col: Collection<QueueItem> = self.db_client.database(&self.database).collection(&self.queue_cl);
        let insert_many_res = col.insert_many(final_vec).await; // not handle this shit

        // stream::iter(queue)
        // .map(|item| {
        //     let col_clone = col.clone();
        //     async move {
        //         let filter = doc! {"id": item.id};
        //         let doc = to_document(&item).ok()?;
        //         let update = doc! {"$setOnInsert": doc};
        //         let opts = UpdateOptions::builder().upsert(true).build();
        //         col_clone.update_one(filter, update).with_options(opts).await.ok()
        //     }
        // })
        // .buffer_unordered(15)  // 10-20 concurrent operations (tune this)
        // .collect::<Vec<_>>()
        // .await;
        // let fut = queue.iter().map(|item| async {
        //     let filter = doc! {"id":item.id};
        //     let doc = to_document(item).expect("Erorr on serialization");
        //     let update = doc! {"$setOnInsert": doc};
        //     let opts = UpdateOptions::builder().upsert(true).build();
        //     col.update_one(filter,update).with_options(opts).await.unwrap()
        // });
        // let result = join_all(fut).await; // ??
        // *self.statistics.entry(ExLibStats::USERS_UPSERTED).or_insert(0) += result.len() as i32;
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
        // redundant
        // if(self.is_recorded(&user.uid).await){ 
        //     println!("{} is already recorded",user.username);
        //     return;
        // }
        let col:Collection<ConnectionUser> = self.db_client
        .database(&self.database)
        .collection(&self.record_cl);

        *self.statistics.entry(ExLibStats::CONNECTION_MADE).or_insert(0) += 1;
        let res = col.insert_one(user).await;
        match res {
            Ok(x) => {
                loop {
                    if let Some(mut guard) = self.record_ref.try_lock(){
                        if guard.insert(user.uid) == false {
                            eprintln!("Duplicate Key found {:}",user.uid);
                        }
                        break;
                    }else {
                        thread::sleep(std::time::Duration::from_millis(1_500));
                    }
                }
            }
            Err(x) => {
                eprintln!("Error on insertring to database {}",x.to_string());
            }
        }
    }
    
    pub async fn is_recorded(&self,uid:&u32)->bool{
        loop {
            if let Some(guard) = self.record_ref.try_lock(){
                return guard.contains(uid);
            }else{
                println!("recorded is taken eeping");
                thread::sleep(std::time::Duration::from_millis(1_500));
            }
        }
        // _____
        // |old|
        // _____
        // let col:Collection<ConnectionUser> = self.db_client
        // .database(&self.database)
        // .collection(&self.record_cl);
        // let res = col.find_one(doc! {
        //     "uid":uid
        // }).await.unwrap();
        // if let Some(_) = res{
        //     return true;
        // }
        // return false;
    }

    pub async fn is_queued(&mut self,uid:&u32)->bool{
        loop {
            if let Some(guard) = self.queue_ref.try_lock(){
                return guard.contains(uid);
            }else{
                println!("queue is taken eeping");
                thread::sleep(std::time::Duration::from_millis(1_500));
            }
        }
        // let col:Collection<ConnectionUser> = self.db_client
        // .database(&self.database)
        // .collection(&self.queue_cl);
        // let res = col.find_one(doc! {
        //     "uid":uid
        // }).await.unwrap();
        // if let Some(_) = res{
        //     return true;
        // }
        // return false;
    }

    pub async fn  get_user(&mut self,username:&String)->ExpectedResponse{
        let line = format!("https://api.github.com/users/{}",username);
        println!("{line}");

        let resp = self.github_client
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
    pub async fn get_follow(&self,username:&str)->(Vec<QueueItem>,Vec<QueueItem>){
        let (follower_res,following_res) = tokio::join!(
            self.github_fetch(username, "followers"),
            self.github_fetch(username, "following")
        );
        let followers = follower_res.into_iter().map(|x|{
            QueueItem{
                id: x.id,
                username: x.login.clone(),
                utype: x.utype.clone()
            }
        }).collect();
        let following = following_res.into_iter().map(|x|{
            QueueItem{
                id: x.id,
                username: x.login.clone(),
                utype: x.utype.clone()
            }
        }).collect();
        // *self.statistics.entry(ExLibStats::FOLLOWING_FETCH).or_insert(0) += (following.len()) as i32;

        return (followers,following);
    }
    // TO ADD: Pagination Handling
    // Linker = "followers"/"following"
    pub async fn github_fetch(&self,username:&str,linker:&str)-> Vec<ExpectedResponse>{
        let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .expect("error on building shit");

        let mut page = 1;
        let mut res = Vec::new();
        loop {
        if page%10 == 0 {
            thread::sleep(std::time::Duration::from_secs(1));
        }
        let line = format!("https://api.github.com/users/{}/{}?per_page=100&page={}",username,linker,page);
        let resp = client
        .request(reqwest::Method::GET, line)
        .header("User-Agent", "DollieSon")
        .bearer_auth(&self.github_token)
        .send().await;
        if let Err(e) = resp {
            thread::sleep(std::time::Duration::from_secs(5));
            continue;
        }
        let resp = resp.expect("AHHH I SHOULD NOT BE HERE");
        if !resp.status().is_success(){
            println!("response error");
        }
        let resp: Result<Vec<ExpectedResponse>, _> = resp.json().await;
        match resp {
            Ok(users) => {
                let ulen = users.len();
                res = res.into_iter().chain(
                    users.into_iter()
                    .filter(|x| !x.utype.contains("Organization"))
                ).collect();
                if ulen < 100{
                    break;
                }
                page+=1;
            }
            Err(_) =>{
                break;
            }
        }
        
        if page >= 20 {
            // println!("{} :Yeah, this guy is too much",username);
            break;
        }
        }
        return res;
    }

    // gets all ids of records in db
    pub async fn get_all_records(&self) -> Vec<u32>{
        let col:Collection<ConnectionUser> = self.db_client
        .database(&self.database)
        .collection(&self.record_cl);
        let mut holder = Vec::new();
        let mut c = col.find(
            doc! {}
        ).await.unwrap();
        while let Some(val) =  c.try_next().await.unwrap(){
            holder.push(val.uid);
        }
        return holder;
    }
    // gets all ids in queue in db
    pub async fn get_all_queue(&self) -> Vec<u32> {
        let col:Collection<QueueItem> = self.db_client
        .database(&self.database)
        .collection(&self.queue_cl);
        let mut holder = Vec::new();
        let mut c = col.find(
            doc! {}
        ).await.unwrap();
        while let Some(val) =  c.try_next().await.unwrap(){
            holder.push(val.id);
        }
        return holder;       
    }
    // pub async fn try_fetch_lock(lock:Arc<Mutex<HashSet<u32>>>) -> MutexGuard<HashSet<u32>>{
    //     loop{
    //         if let Some(res) = lock.try_lock(){
    //             return res;
    //         }else{
    //             thread::sleep(std::time::Duration::from_millis(1_500));
    //         }
    //     }
    // }
}
