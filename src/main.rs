use std::{collections::{HashMap, HashSet}, env, hash::Hash, ops::Mul, slice::GetDisjointMutError, sync::Arc, time::Instant};

use chrono::Utc;
use dotenvy::dotenv;
use futures::{future::join_all, lock::Mutex};
use mongodb::{Client, Collection, bson::{doc, to_document}, options::{FindOneAndDeleteOptions, UpdateOptions}};
use serde::{Deserialize, Serialize};
use tokio::time::sleep;
use std::time::Duration;
use crate::ExLib::{model::{ConnectionUnit, ConnectionUser, ExpectedResponse, QueueItem}, service::ExLibService};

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
    // println!("Hello, world!");
    let program_start = Instant::now();
    dotenv().ok();
    let mongo_uri = env::var("MONGO_URI").expect("MONGO URI NOT FOOUND");
    let token = env::var("TOKEN").expect("TOKEN NOT FOOUND");
    
    let sh_queue = Arc::new(Mutex::new(HashSet::<u32>::new()));
    let sh_record = Arc::new(Mutex::new(HashSet::<u32>::new()));
    let u32_size = size_of::<u32>();

    let queue_refer = Arc::clone(&sh_queue);
    let record_refer = Arc::clone(&sh_record);

    println!("Parsing recorded nodes to hashset..");
    let mut rec_guard = record_refer.lock().await;
    let rec = get_all_records().await;
    rec_guard.extend(rec.into_iter());
    println!("len: {} , total size {}",rec_guard.capacity(),rec_guard.capacity() * u32_size );
    drop(rec_guard);

    println!("Parsing queue to hashset");
    let mut que_guard = queue_refer.lock().await;
    let que = get_all_queue().await;
    que_guard.extend(que.into_iter());       
    println!("len: {} , total size {}",que_guard.capacity(),que_guard.capacity() * u32_size );
    drop(que_guard);

    let start_wth_time = Instant::now();
    // queue_start(mongo_uri, token).await;
    start_with(mongo_uri, token, "DollieSon".to_string(),Arc::clone(&sh_queue),Arc::clone(&sh_record)).await;
    // fetch_all_sins(&mongo_uri, &token).await;
    let elapse_start = start_wth_time.elapsed();
    let total_elapsed = program_start.elapsed();
    println!("start_with() took {:.3?} ({} s or {} ms)", elapse_start,elapse_start.as_secs_f64() , elapse_start.as_secs_f64() * 1000.0);
    println!("main took {:.3?} ({} s or {} ms)", total_elapsed,total_elapsed.as_secs_f64(), total_elapsed.as_secs_f64() * 1000.0);
}

async fn fetch_all_sins(uri: &String,token: &String) -> HashSet<u32> {
    let sh_queue = Arc::new(Mutex::new(HashSet::<u32>::new()));
    let sh_record = Arc::new(Mutex::new(HashSet::<u32>::new()));
    use std::mem::{size_of,size_of_val};
    let mut service = ExLibService::new(
        "github_linked_db".to_string(), 
        "Queue".to_string(),
        "Record".to_string(), 
        token.to_string(), 
        uri.to_string(),
        Arc::clone(&sh_record),
        Arc::clone(&sh_queue)
    ).await;
    let set:HashSet<u32> = service.get_all_records().await.into_iter().collect();
    // basic facts
    let shallow = size_of_val(&set);               // struct on the stack
    let len = set.len();                           // number of elements stored
    let cap = set.capacity();                      // capacity (buckets / slots)
    let elem_size = size_of::<i32>();              // size of each element

    // simple, practical approximation:
    // - shallow struct + heap for the table (we approximate heap by cap * size_of::<T>())
    // Note: HashSet stores elements in the table itself, so cap * elem_size is a reasonable estimate for primitive types.
    let approx_heap = cap * elem_size;
    let approx_total = shallow + approx_heap;

    println!("shallow (struct)      = {} bytes", shallow);
    println!("len                   = {}", len);
    println!("capacity               = {}", cap);
    println!("size_of::<i32>()      = {} bytes", elem_size);
    println!("approx heap (cap * elem_size) = {} bytes", approx_heap);
    println!("approx total (shallow + heap) = {} bytes", approx_total);
    return set;
}


async fn main_loop(info:&QueueItem,service:&mut ExLibService){
    if service.is_recorded(&info.id).await{
        println!("x-");
        return;
    }
    // println!("Getting Account Info : {}",info.username);
    let mut res = ConnectionUser{
        uid: info.id,
        username:info.username.clone(),
        followers:Vec::new(), // temp
        following:Vec::new(), // temp
        last_updated:Utc::now(),
        utype:info.utype.clone()
    };   
    // println!("Getting Acc Followers/ing");
    let follow = service.get_follow(&res.username).await;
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
    // println!("Parsed Github API");
    service.insert_Connection( &res).await;
    // println!("Sending Followers/ing");
    //check if they already exist in database
    service.upsert_queue(follow.0).await;
    service.upsert_queue(follow.1).await;
}

async fn queue_start(uri:String,token:String,sh_que:Arc<Mutex<HashSet<u32>>>, sh_rec: Arc<Mutex<HashSet<u32>>>){
    let mut service = ExLibService::new(
        "github_linked_db".to_string(), 
        "Queue".to_string(),
        "Record".to_string(), 
        token.to_string(), 
        uri,
        Arc::clone(&sh_rec),
        Arc::clone(&sh_que)
    ).await;
    let mut info = QueueItem { id: 0, username: "Something".to_string() ,utype: "User".to_string() };
    let mut loops = 1;
    loop {
        let topmost = service.get_topQueue().await;
        if let Ok(x) = topmost{
            let something = x.unwrap();
            // println!("topmost :{}",something.username);
            info = something;
        } else if let Err(e) = topmost {
            println!("Queue is empty / {}",e.to_string());
            break;
        }

        main_loop(&info, &mut service).await; // most important stuff

        if loops%10 == 0 {
            // println!("Waiting for a moment...");
            println!("{} loops",loops);
            sleep(Duration::from_secs(3)).await;
        }
        loops +=1;
        if loops >= 200 {
            break;
        }
    }
}
async fn start_with(uri:String,token:String,username:String, sq:Arc<Mutex<HashSet<u32>>>,sr:Arc<Mutex<HashSet<u32>>>){
    let sh_queue = Arc::clone(&sq);
    let sh_record = Arc::clone(&sr);
    let mut service = ExLibService::new(
        "github_linked_db".to_string(), 
        "Queue".to_string(),
        "Record".to_string(), 
        token.to_string(), 
        uri.to_string(),
        Arc::clone(&sh_record),
        Arc::clone(&sh_queue)
    ).await;
    let search = service.get_user(&username).await;
    let info = QueueItem { 
        id: search.id, 
        username: search.login,
        utype: search.utype
    };
    println!("fetched user");
    if(!(service.is_queued(&info.id).await) && !(service.is_recorded(&info.id).await)){
        service.upsert_queue(vec![info]).await;
    }
    let mut handle = Vec::new();
    println!("deploying clones");
    for _ in 0..3{
        let uri_t = uri.clone();
        let token_t = token.clone();
        let sq = Arc::clone(&sh_queue);
        let sr = Arc::clone(&sh_record);
        let h = tokio::spawn(async move{
            queue_start(uri_t, token_t,sq,sr).await;
        });
        handle.push(h);
    }
    let res = join_all(handle).await;
    for (ind,r) in res.into_iter().enumerate(){
        match r {
            Ok(x)=>{
                println!("{} task success",ind);
            }
            Err(x)=>{
                println!("{} task error {:?}",ind,x);
            }
        }
    }
}
