use actix::Actor;
use lib::repartidor::rider::Rider;
use lib::repartidor::rider_listener::RiderListener;
use lib::repartidor::rider_sender::RiderSender;
use std::{env, process};

#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();

    if args.len() != 4 {
        eprintln!("Uso: cargo run --bin repartidor <x> <y> <id>");
        process::exit(1);
    }

    let x: i32 = args[1].parse().unwrap_or_else(|_| {
        eprintln!("Error: x debe ser un número entero");
        process::exit(1);
    });

    let y: i32 = args[2].parse().unwrap_or_else(|_| {
        eprintln!("Error: y debe ser un número entero");
        process::exit(1);
    });

    let id: String = args[3].parse().unwrap_or_else(|_| {
        eprintln!("Error: y debe ser un número entero");
        process::exit(1);
    });

    println!("Coordenadas iniciales: ({}, {})", x, y);

    let sender = RiderSender::new().start();
    let rider = Rider::new(sender.clone(), x, y, id.clone()).start();
    let _listener = RiderListener::new(sender, rider.clone(), id.clone()).start();
    tokio::signal::ctrl_c().await.unwrap();
}
