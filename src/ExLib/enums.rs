#[derive(Hash,Eq,PartialEq,Debug)]
pub enum ExLibStats{
    QUEUE_POPPED, // queue popped from recorded db
    CONNECTION_MADE, // connection inserted in db
    FOLLOWING_FETCH, // times github fetched following
    FOLLOWER_FETCH, // times github fetched followers
    USER_FETCH, // times fetched user_profile from github
    USERS_UPSERTED,
}