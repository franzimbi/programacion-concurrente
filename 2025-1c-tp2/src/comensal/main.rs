use actix::prelude::*;
use lib::comensal::cliente::Comensal;
use lib::common::protocolo::PedidoStruct;
use rand::Rng;
use std::env;

fn main() {
    let system = System::new();

    system.block_on(async {
        let args: Vec<String> = env::args().collect();
        if args.len() != 3 {
            eprintln!("[Main] Faltan argumentos de posicion");
            std::process::exit(1);
        }

        let x: i32 = args[1].parse().unwrap_or_else(|_| {
            eprintln!("[Main] Error: '{}' no es un número entero válido", args[1]);
            std::process::exit(1);
        });

        let y: i32 = args[2].parse().unwrap_or_else(|_| {
            eprintln!("[Main] Error: '{}' no es un número entero válido", args[2]);
            std::process::exit(1);
        });

        let id_random = rand::rng().random_range(1000..=9999);

        Comensal {
            id_comensal: id_random,
            pedido: PedidoStruct {
                x,
                y,
                monto: 100,
                id: id_random,
            },
            central: None,
            auth_pago: None,
            communicator: None,
        }
        .start();
    });

    if let Err(e) = system.run() {
        println!("[Main] Error Running System: {:?}", e);
    }
}
