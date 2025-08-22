use actix::Actor;
use actix_rt::System;
use lib::coordinador::coordinator_listener::BullyCoordinator;
use lib::coordinador::coordinator_sender::CoordinatorSender;
use lib::coordinador::mensajes::{IsLeader, SetBullyCoordinator};
use std::env;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let args: Vec<String> = env::args().collect();
    let coordinator_id: u16 = if args.len() > 1 {
        args[1].parse().unwrap_or(0)
    } else {
        0
    };

    if coordinator_id >= 3 {
        println!("ID debe ser 0, 1 o 2");
        return Ok(());
    }

    let system = System::new();

    system.block_on(async {
        let coordinator_sender = CoordinatorSender::new().start();

        let bully_coordinator =
            BullyCoordinator::new(coordinator_id, coordinator_sender.clone()).start();

        coordinator_sender.do_send(SetBullyCoordinator {
            bully_addr: bully_coordinator.clone(),
        });

        let bully_addr = bully_coordinator.clone();
        actix::spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;

            let mut interval = actix::clock::interval(Duration::from_secs(10));

            loop {
                interval.tick().await;

                match bully_addr.send(IsLeader).await {
                    Ok(_is_leader) => {
                        // if is_leader {
                        //     println!(
                        //         "[ID:{}] SOY EL LÍDER (Bully) - Backups activos",
                        //         coordinator_id
                        //     );
                        // } else {
                        //     println!("[ID:{}] Soy follower - Recibiendo backups", coordinator_id);
                        // }
                    }
                    Err(e) => {
                        println!("[ID:{}] Error consultando liderazgo: {}", coordinator_id, e);
                    }
                }
            }
        });

        let bully_addr_sync = bully_coordinator.clone();
        actix::spawn(async move {
            tokio::time::sleep(Duration::from_secs(30)).await;

            let mut sync_interval = actix::clock::interval(Duration::from_secs(60));

            loop {
                sync_interval.tick().await;
                match bully_addr_sync.send(IsLeader).await {
                    Ok(false) => {
                        // println!(
                        //     " [ID:{}] Verificando necesidad de sincronización...",
                        //     coordinator_id
                        // );
                    }
                    Ok(true) => {}
                    Err(_) => {
                        println!(
                            " [ID:{}] Error en verificación de sincronización",
                            coordinator_id
                        );
                    }
                }
            }
        });

        actix::spawn(async move {
            let mut status_interval = actix::clock::interval(Duration::from_secs(30));

            loop {
                status_interval.tick().await;
            }
        });

        tokio::signal::ctrl_c()
            .await
            .expect("Failed to listen for ctrl-c");
    });

    Ok(())
}
