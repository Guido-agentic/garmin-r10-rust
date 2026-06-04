use std::time::Duration;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};

use btleplug::api::{Central, Manager as _, Peripheral as _, ScanFilter, WriteType};
use btleplug::platform::{Manager, Peripheral};
use futures::stream::StreamExt;
use colored::*;
use rusqlite::{Connection, Result};
use chrono::Local;

// ============================================
// DATABASE
// ============================================

#[derive(Debug, Clone)]
struct ShotData {
    timestamp: String,
    ball_speed: f64,
    launch_angle: f64,
    backspin: i32,
    carry: f64,
    total: f64,
}

struct ShotDatabase {
    conn: Connection,
}

impl ShotDatabase {
    fn new(db_name: &str) -> Result<Self> {
        let conn = Connection::open(db_name)?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS shots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                ball_speed REAL,
                launch_angle REAL,
                backspin INTEGER,
                carry_dist REAL,
                total_dist REAL,
                club TEXT
            )",
            [],
        )?;
        Ok(Self { conn })
    }
    
    fn save_shot(&self, shot: &ShotData, club: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO shots (timestamp, ball_speed, launch_angle, backspin, carry_dist, total_dist, club)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            [
                &shot.timestamp,
                &shot.ball_speed.to_string(),
                &shot.launch_angle.to_string(),
                &shot.backspin.to_string(),
                &shot.carry.to_string(),
                &shot.total.to_string(),
                club,
            ],
        )?;
        Ok(())
    }
}

// ============================================
// CONSTANTS
// ============================================

const R10_ADDRESS: &str = "E4:7B:DD:3F:78:D7";

// ============================================
// BLUETOOTH
// ============================================

async fn run_bluetooth(sender: tokio::sync::mpsc::UnboundedSender<String>, 
                        shot_sender: tokio::sync::mpsc::UnboundedSender<ShotData>) {
    sender.send("connecting".to_string()).unwrap();
    println!("{}", "🔍 Connecting to Bluetooth...".yellow());
    
    let manager = Manager::new().await.unwrap();
    let adapters = manager.adapters().await.unwrap();
    let central = adapters.first().unwrap();
    
    println!("{}", "🔍 Scanning for R10...".yellow());
    sender.send("scanning".to_string()).unwrap();
    
    central.start_scan(ScanFilter::default()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    
    let peripherals = central.peripherals().await.unwrap();
    let mut device: Option<Peripheral> = None;
    
    for peripheral in peripherals {
        if let Ok(Some(props)) = peripheral.properties().await {
            let addr = props.address.to_string();
            let name = props.local_name.unwrap_or_default();
            println!("Found: {} - '{}'", addr, name);
            if addr.to_uppercase() == R10_ADDRESS || name.contains("R10") {
                device = Some(peripheral);
                println!("{}", "✅ Found R10!".green());
                break;
            }
        }
    }
    
    central.stop_scan().await.unwrap();
    
    let peripheral = match device {
        Some(p) => p,
        None => {
            sender.send("error:Device not found".to_string()).unwrap();
            return;
        }
    };
    
    if let Err(e) = peripheral.connect().await {
        sender.send(format!("error:Connection failed: {}", e)).unwrap();
        return;
    }
    
    println!("{}", "✅ Connected to R10!".green());
    sender.send("connected".to_string()).unwrap();
    
    peripheral.discover_services().await.unwrap();
    
    // Characteristics are in a BTreeSet, iterate over it directly
    let mut measurement_char = None;
    let mut writer_char = None;
    let mut control_char = None;
    
    for characteristic in peripheral.characteristics().into_iter() {
        let uuid = characteristic.uuid.to_string().to_lowercase();
        if uuid.contains("6a4e3401") {
            measurement_char = Some(characteristic);
            println!("Found measurement characteristic");
        } else if uuid.contains("6a4e2822") {
            writer_char = Some(characteristic);
            println!("Found writer characteristic");
        } else if uuid.contains("6a4e3402") {
            control_char = Some(characteristic);
            println!("Found control point");
        }
    }
    
    let measurement = match measurement_char {
        Some(c) => c,
        None => {
            sender.send("error:No measurement char".to_string()).unwrap();
            return;
        }
    };
    
    peripheral.subscribe(&measurement).await.unwrap();
    println!("{}", "✅ Subscribed to notifications".green());
    
    if let Some(w) = writer_char {
        let _ = peripheral.write(&w, &[0x01], WriteType::WithoutResponse).await;
        println!("Writer written");
    }
    if let Some(c) = control_char {
        let _ = peripheral.write(&c, &[0x01], WriteType::WithoutResponse).await;
        println!("Control point written");
    }
    
    println!("{}", "🏌️  R10 READY! Hit a ball!".green().bold());
    sender.send("ready".to_string()).unwrap();
    
    let mut notifications = peripheral.notifications().await.unwrap();
    
    while let Some(notification) = notifications.next().await {
        let data = &notification.value;
        if data.len() > 0 && data[0] != 0 {
            println!("📊 Raw data ({} bytes): {:02x?}", data.len(), &data[..std::cmp::min(20, data.len())]);
            
            // Try to parse ball speed from raw data (simple heuristic)
            for i in 0..data.len().saturating_sub(4) {
                let val = (data[i] as f64) + (data[i+1] as f64) / 256.0;
                if val > 20.0 && val < 100.0 {
                    let ball_speed = val;
                    let shot = ShotData {
                        timestamp: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
                        ball_speed,
                        launch_angle: 12.0 + (data[i+2] as f64) * 0.1,
                        backspin: 2000 + (data[i+3] as i32) * 10,
                        carry: ball_speed * 2.5,
                        total: ball_speed * 3.0,
                    };
                    let _ = shot_sender.send(shot);
                    break;
                }
            }
        }
    }
}

// ============================================
// MAIN
// ============================================

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", "═".repeat(60));
    println!("{}", "🏌️  GARMIN R10 MONITOR".green().bold());
    println!("{}", "═".repeat(60));
    println!();
    println!("Commands: driver, 3wood, 7iron, 9iron, pw, sw, quit");
    println!();
    
    let db = ShotDatabase::new("golf_data.db")?;
    let club = Arc::new(Mutex::new("Driver".to_string()));
    let running = Arc::new(AtomicBool::new(true));
    
    let (status_tx, mut status_rx) = tokio::sync::mpsc::unbounded_channel();
    let (shot_tx, mut shot_rx) = tokio::sync::mpsc::unbounded_channel();
    
    // Bluetooth task
    let bt_handle = tokio::spawn(async move {
        run_bluetooth(status_tx, shot_tx).await;
    });
    
    // Status handler
    let status_handle = tokio::spawn(async move {
        while let Some(status) = status_rx.recv().await {
            match status.as_str() {
                "connected" => println!("{}", "✅ Connected! Ready to hit!".green()),
                "ready" => println!("{}", "🏌️  Ready! Hit a ball!".green().bold()),
                s if s.starts_with("error") => println!("{}", format!("❌ {}", s).red()),
                _ => {}
            }
        }
    });
    
    // Shot handler
    let db_clone = db;
    let club_clone = club.clone();
    let shot_handle = tokio::spawn(async move {
        while let Some(shot) = shot_rx.recv().await {
            println!("\n{}", "═".repeat(50));
            println!("{}", "🏌️  SHOT!".green().bold());
            println!("  Ball Speed: {:.1} m/s", shot.ball_speed);
            println!("  Launch Angle: {:.1}°", shot.launch_angle);
            println!("  Backspin: {} rpm", shot.backspin);
            println!("  Carry: {:.1} m", shot.carry);
            println!("  Total: {:.1} m", shot.total);
            {
                let club_guard = club_clone.lock().unwrap();
                println!("  Club: {}", *club_guard);
            }
            println!("{}", "═".repeat(50));
            
            if let Err(e) = db_clone.save_shot(&shot, &*club_clone.lock().unwrap()) {
                eprintln!("Error saving: {}", e);
            } else {
                println!("{}", "✓ Saved to database".green());
            }
            println!();
        }
    });
    
    // Handle Ctrl+C
    let r = running.clone();
    ctrlc::set_handler(move || {
        println!("\n{}", "Shutting down...".yellow());
        r.store(false, Ordering::SeqCst);
    })?;
    
    // Handle user input
    let club_input = club.clone();
    let running_input = running.clone();
    std::thread::spawn(move || {
        let mut input = String::new();
        while running_input.load(Ordering::SeqCst) {
            input.clear();
            if std::io::stdin().read_line(&mut input).is_err() {
                break;
            }
            let cmd = input.trim().to_lowercase();
            let cmd_clone = cmd.clone();
            match cmd.as_str() {
                "quit" | "exit" => break,
                "driver" => *club_input.lock().unwrap() = "Driver".to_string(),
                "3wood" => *club_input.lock().unwrap() = "3 Wood".to_string(),
                "7iron" => *club_input.lock().unwrap() = "7 Iron".to_string(),
                "9iron" => *club_input.lock().unwrap() = "9 Iron".to_string(),
                "pw" => *club_input.lock().unwrap() = "PW".to_string(),
                "sw" => *club_input.lock().unwrap() = "SW".to_string(),
                _ if !cmd.is_empty() => {
                    *club_input.lock().unwrap() = cmd_clone;
                    println!("Club set to: {}", cmd);
                }
                _ => {}
            }
        }
    });
    
    // Wait for completion
    while running.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    
    bt_handle.abort();
    status_handle.abort();
    shot_handle.abort();
    
    println!("{}", "Goodbye!".green());
    Ok(())
}
