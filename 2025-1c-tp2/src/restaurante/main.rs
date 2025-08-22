use actix::{Actor, System};
use lib::restaurante::distribuidor_pedidos::DistribuidorPedidos;
use lib::restaurante::pedidos_receiver::PedidosReceiver;
use lib::restaurante::restaurant_sender::RestauranteSender;
use lib::restaurante::restaurante_listener::RestauranteListener;
use serde_json::Value;
use std::{env, fs};

fn buscar_info_restaurante(nombre_buscado: &str) -> Option<(String, (i32, i32))> {
    let contenido = fs::read_to_string("configuracion/restaurantes.json").ok()?;
    let json: Value = serde_json::from_str(&contenido).ok()?;

    json.as_array()?.iter().find_map(|item| {
        let nombre = item.get("nombre")?.as_str()?;
        let direccion = item.get("direccion")?.as_str()?;
        let posicion_array = item.get("posicion")?.as_array()?;
        let x = posicion_array.first()?.as_i64()? as i32;
        let y = posicion_array.get(1)?.as_i64()? as i32;

        if nombre == nombre_buscado {
            Some((direccion.to_string(), (x, y)))
        } else {
            None
        }
    })
}

fn main() {
    let system = System::new();

    system.block_on(async {
        let args: Vec<String> = env::args().collect();

        if args.len() != 2 {
            eprintln!("Falta nombre de restaurante como argumento");
            std::process::exit(1);
        }

        let nombre_restaurante: String = args[1].clone();
        let (direccion, posicion) = match buscar_info_restaurante(&nombre_restaurante) {
            Some(data) => data,
            None => {
                println!(
                    "Restaurante '{}' no encontrado en la configuración",
                    nombre_restaurante
                );
                std::process::exit(1);
            }
        };

        println!(
            "Restaurante: {}, Dirección: {}, Posición: {:?}",
            nombre_restaurante, direccion, posicion
        );

        let direccion_resto = direccion.clone();
        let sender = RestauranteSender::new(nombre_restaurante).start();
        let coordinador_addresses = "127.0.0.1:9000".to_string();
        let distribuidor =
            DistribuidorPedidos::new(sender.clone(), coordinador_addresses.clone()).start();
        let coordinador =
            PedidosReceiver::new(distribuidor, posicion, direccion.clone(), sender.clone()).start();
        let _listener =
            RestauranteListener::new(direccion_resto.clone(), coordinador.clone(), sender).start();

        // tokio::signal::ctrl_c().await.unwrap();
    });

    if let Err(e) = system.run() {
        println!("[Main] Error al correr el sistema Actix: {:?}", e);
    }
}
