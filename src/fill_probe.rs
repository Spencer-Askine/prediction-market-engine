//! Optional measurement only. No order client, trading state or back channel.
use crate::{
    feeds,
    kbook::{Handled, KFeed},
    sign::Signer,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    cell::Cell,
    collections::{hash_map::RandomState, HashMap},
    fs::OpenOptions,
    hash::BuildHasher,
    io::Write,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{sync_channel, SyncSender},
        OnceLock,
    },
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;

type Stamp = (u64, u64, u16);
struct Probe {
    base: Instant,
    tx: SyncSender<Value>,
    scope: tokio::sync::watch::Sender<Vec<String>>,
    hash: RandomState,
}
static PROBE: OnceLock<Probe> = OnceLock::new();
static DROPS: AtomicU64 = AtomicU64::new(0);
thread_local! {
    static STAMPS:Cell<[Stamp;2]>=const{Cell::new([(0,0,0);2])};
}
fn us() -> u64 {
    PROBE
        .get()
        .map_or(0, |p| p.base.elapsed().as_micros() as u64)
}
fn key(s: &str) -> String {
    PROBE
        .get()
        .map_or_else(|| s.to_string(), |p| format!("{:016x}", p.hash.hash_one(s)))
}
fn emit(v: Value) {
    if let Some(p) = PROBE.get() {
        if p.tx.try_send(v).is_err() {
            DROPS.fetch_add(1, Ordering::Relaxed);
        }
    }
}
pub fn enabled() -> bool {
    PROBE.get().is_some()
}
pub fn scope(t: Vec<String>) {
    if let Some(p) = PROBE.get() {
        let _ = p.scope.send(t);
    }
}
pub fn begin(pm: bool) {
    if enabled() {
        STAMPS.with(|c| {
            let mut s = c.get();
            s[pm as usize] = (us(), 0, 0);
            c.set(s);
        })
    }
}
pub fn response(pm: bool, status: u16) {
    if enabled() {
        let now = us();
        STAMPS.with(|c| {
            let mut s = c.get();
            let x = &mut s[pm as usize];
            x.1 = now;
            x.2 = status;
            c.set(s);
        })
    }
}
pub fn pair(attempt: &str, tk: Option<&str>, yes: Option<bool>) {
    if enabled() {
        emit(json!({"kind":"pair","attempt":attempt,"ticker":tk,"yes":yes}));
    }
}
pub fn done(pm: bool, q: &crate::engine::OrderReq, r: Option<&crate::live::common::OrderResult>) {
    if !enabled() {
        return;
    }
    let now = us();
    let (send, reply, status) = STAMPS.with(|c| {
        let mut s = c.get();
        let old = s[pm as usize];
        s[pm as usize] = (0, 0, 0);
        c.set(s);
        old
    });
    if send == 0 {
        return;
    }
    emit(
        json!({"kind":"http","venue":if pm{"pm"}else{"kalshi"},"attempt":q.attempt_id,
 "stage":q.stage,"send":send,"reply":reply,"done":now,"http_status":status,
 "id":r.and_then(|r|r.order_id.as_deref()).filter(|x|!x.is_empty()).map(key),
 "qty":r.and_then(|r|r.filled_qty),"status":r.map(|r|&r.status),
 "exchange":r.and_then(|r|r.t_exch.as_ref()).filter(|x|x.is_string()||x.is_number())}),
    );
}
fn ident(v: &Value) -> Option<&str> {
    v.as_str().filter(|s| !s.is_empty() && s.len() < 256)
}
fn fill(pm: bool, v: &Value, at: u64) -> Option<Value> {
    let (order, id, qty, time) = if pm {
        let e = v.pointer("/orderSubscriptionUpdate/execution")?;
        if !matches!(
            e["type"].as_str()?,
            "EXECUTION_TYPE_FILL" | "EXECUTION_TYPE_PARTIAL_FILL"
        ) {
            return None;
        }
        (
            ident(&e["order"]["id"])?,
            ident(&e["id"]).or_else(|| ident(&e["tradeId"]))?,
            &e["lastShares"],
            [
                "transactTime",
                "transact_time_ms",
                "timestamp",
                "createTime",
            ]
            .iter()
            .find_map(|k| e.get(*k)),
        )
    } else {
        if v["type"] != "fill" {
            return None;
        }
        let m = &v["msg"];
        (
            ident(&m["order_id"])?,
            ident(&m["trade_id"])?,
            &m["count_fp"],
            m.get("ts_ms"),
        )
    };
    let n = qty.as_f64().or_else(|| qty.as_str()?.parse::<f64>().ok())?;
    if !n.is_finite() || n <= 0.0 {
        return None;
    }
    Some(
        json!({"kind":"fill","venue":if pm{"pm"}else{"kalshi"},"at":at,"id":key(order),"exec":key(id),
 "qty":n,"exchange":time.filter(|x|x.is_number()||x.is_string())}),
    )
}
fn status(name: &str, what: &str) {
    emit(json!({"kind":"health","stream":name,"state":what,"at":us()}))
}
async fn listen(
    name: &'static str,
    signer: &Signer,
    mut scope: tokio::sync::watch::Receiver<Vec<String>>,
) {
    let pm = name == "pm";
    let mirror = name == "book";
    let mut delay = 1u64;
    loop {
        let started = Instant::now();
        let result:Result<(),()>=async {
 let (host,path)=if pm{(feeds::PM_WS_HOST,"/v1/ws/private")}else{(feeds::KALSHI_WS_HOST,feeds::KALSHI_WS_PATH)};
 let req=feeds::signed_request(host,path,signer).map_err(|_|())?;
 let (mut ws,_)=timeout(Duration::from_secs(10),tokio_tungstenite::connect_async(req)).await.map_err(|_|())?.map_err(|_|())?;
 let mut book=KFeed::new(12); let mut seq=0;
 let mut last:HashMap<String,(Option<f64>,Option<f64>,u64)>=HashMap::new();
 if mirror{
    let t=scope.borrow_and_update().clone();
    if t.is_empty()||t.len()>12{return Err(())}
    book.sync_to(&t);book.on_connect();
    for msg in book.take_cmds(&mut seq){ws.send(Message::Text(msg)).await.map_err(|_|())?;}
 }else{
    let sub=if pm{json!({"subscribe":{"requestId":"observe-orders","subscriptionType":"SUBSCRIPTION_TYPE_ORDER","marketSlugs":[]}})}
    else{json!({"id":1,"cmd":"subscribe","params":{"channels":["fill"]}})};
    ws.send(Message::Text(sub.to_string())).await.map_err(|_|())?;
 }
 status(name,"sent");
 loop {
    let next=tokio::select!{
        _=scope.changed(),if mirror=>return Ok(()),
        msg=timeout(Duration::from_secs(90),ws.next())=>msg.map_err(|_|())?
    };
    let at=us();
    let raw=match next.ok_or(())?.map_err(|_|())? {
        Message::Ping(_)=>{ws.flush().await.map_err(|_|())?;continue},
        Message::Close(_)=>return Err(()),
        Message::Text(t)=>t.into_bytes(),Message::Binary(t)=>t,_=>continue
    };
    if mirror {
        match book.handle(&raw,feeds::wall_ms()){
        Handled::Book(tk)=>{
            if let Some(b)=book.books.get(&tk).filter(|b|b.seq_ok){
                let y=b.ask(true).map(|x|x.0);let n=b.ask(false).map(|x|x.0);
                if last.get(&tk).is_some_and(|l|l.0==y && l.1==n && at.saturating_sub(l.2)<100_000){continue}
                emit(json!({"kind":"quote","at":at,"ticker":tk,"yes":y,"no":n}));
                last.insert(tk,(y,n,at));
            }
        }
        Handled::Gap=>return Err(()),
        Handled::Subscribed=>status(name,"ack"),
        _=>{}
        }
    }else if let Ok(v)=serde_json::from_slice::<Value>(&raw){
        if v["type"]=="error" || v.get("error").is_some_and(|e|!e.is_null()){status(name,"error");return Err(())}
        if v["type"]=="subscribed" || v.get("orderSubscriptionSnapshot").is_some(){status(name,"ack");}
        if let Some(row)=fill(pm,&v,at){emit(row)}
        else if v["type"]=="fill" || v.pointer("/orderSubscriptionUpdate/execution/type").and_then(Value::as_str).is_some_and(|t|t.ends_with("_FILL")){status(name,"unparsed_fill");}
    }else{status(name,"unparsed_frame");}
 }
 }.await;
        status(name, "down");
        if result.is_ok() {
            delay = 1;
            continue;
        }
        if started.elapsed().as_secs() > 60 {
            delay = 1
        }
        sleep(Duration::from_secs(delay)).await;
        delay = (delay * 2).min(60);
    }
}
pub fn start(path: &Path, k: Signer, p: Signer, tks: Vec<String>) -> Result<(), String> {
    if enabled() || !path.is_absolute() {
        return Err("observer requires a fresh absolute file path".into());
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .map_err(|_| "observer file unavailable")?;
    let (tx, rx) = sync_channel::<Value>(8192);
    let (scope, watch) = tokio::sync::watch::channel(tks);
    let base = Instant::now();
    let wall = crate::tm::now_utc();
    std::thread::Builder::new()
        .name("observer-log".into())
        .spawn(move || {
            let mut bytes = 0;
            while let Ok(mut v) = rx.recv() {
                v["drops"] = json!(DROPS.load(Ordering::Relaxed));
                let mut line = v.to_string();
                line.push('\n');
                bytes += line.len();
                if bytes > 256 * 1024 * 1024 || file.write_all(line.as_bytes()).is_err() {
                    eprintln!("observer output stopped: size limit or write error");
                    break;
                }
            }
        })
        .map_err(|_| "observer writer unavailable")?;
    PROBE
        .set(Probe {
            base,
            tx,
            scope,
            hash: RandomState::new(),
        })
        .map_err(|_| "observer already active")?;
    emit(json!({"kind":"start","utc_us":wall,"version":1}));
    std::thread::Builder::new()
        .name("observer-ws".into())
        .spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                status("observer", "runtime_failed");
                return;
            };
            rt.block_on(async {
                tokio::join!(
                    listen("pm", &p, watch.clone()),
                    listen("kalshi", &k, watch.clone()),
                    listen("book", &k, watch)
                );
            });
        })
        .map_err(|_| "observer WS thread unavailable")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pm_partial() {
        let mut v = json!({"orderSubscriptionUpdate":{"execution":{"order":{"id":"a"},"id":"b","type":"EXECUTION_TYPE_PARTIAL_FILL","lastShares":"0.25"}}});
        let row = fill(true, &v, 55).unwrap();
        assert_eq!(row["qty"], 0.25);
        assert_eq!(row["at"], 55);
        v["orderSubscriptionUpdate"]["execution"]["type"] = json!("EXECUTION_TYPE_CANCELED");
        assert!(fill(true, &v, 44).is_none());
        assert!(fill(true, &json!({"orderSubscriptionSnapshot":{}}), 1).is_none());
    }
    #[test]
    fn k_fill() {
        let mut v = json!({"type":"fill","msg":{"trade_id":"a","order_id":"b","ts_ms":123,"count_fp":"2.00"}});
        assert_eq!(fill(false, &v, 12).unwrap()["exchange"], 123);
        v["msg"]["count_fp"] = json!("NaN");
        assert!(fill(false, &v, 5).is_none());
    }
}
