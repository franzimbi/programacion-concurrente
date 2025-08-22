use crate::common::protocolo::{MensajeRecibido, recibir_mensaje};
use crate::repartidor::mensajes::{
    EnviarIdentificacion, NuevaOrden, OrdenAEntregar, OrdenCancelada, RegistrarConexion,
};
use crate::repartidor::rider::Rider;
use crate::repartidor::rider_sender::RiderSender;
// use actix::prelude::*;
use actix::{Actor, Addr, Context};
use std::io::ErrorKind;
use std::time::Duration;
use tokio::io::ReadHalf;
use tokio::net::TcpStream;

/// Actor encargado de escuchar mensajes del coordinador y gestionar la reconexión automática para el rider.
pub struct RiderListener {
    pub sender: Addr<RiderSender>,
    pub rider: Addr<Rider>,
    pub rider_id: String,
}

impl RiderListener {
    pub fn new(sender: Addr<RiderSender>, rider: Addr<Rider>, rider_id: String) -> Self {
        Self {
            sender,
            rider,
            rider_id,
        }
    }

    /// Intenta conectar al coordinador en el puerto 9000, con reintentos y reconexión automática
    async fn conectar_al_coordinador(
        sender: Addr<RiderSender>,
        rider: Addr<Rider>,
        rider_id: String,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let direccion = "127.0.0.1:9000";
        let max_intentos = 10;
        let mut intentos = 0;

        loop {
            intentos += 1;
            // println!(
            //     "[Rider] Intento {}/{} - Conectando a {}",
            //     intentos, max_intentos, direccion
            // );

            match TcpStream::connect(direccion).await {
                Ok(stream) => {
                    // println!("[RiderListener] Conectado con {}", direccion);
                    let (reader, writer) = tokio::io::split(stream);

                    sender.do_send(RegistrarConexion {
                        id: rider_id.clone().to_string(),
                        writer,
                    });

                    Self::iniciar_recepcion_con_reconexion(
                        reader,
                        direccion.to_string(),
                        sender.clone(),
                        rider.clone(),
                    )
                    .await;

                    println!("[RiderListener] Conexión perdida, reintentando...");
                    break;
                }
                Err(e) => {
                    // println!("[Rider] Error conectando (intento {}): {}", intentos, e);

                    if intentos >= max_intentos {
                        println!("[Rider] Máximo de intentos alcanzado, abandonando...");
                        return Err(Box::new(e));
                    }

                    let delay = std::cmp::min(intentos * 2, 10);
                    // println!(
                    //     "[Rider] Esperando {} segundos antes del siguiente intento...",
                    //     delay
                    // );
                    tokio::time::sleep(Duration::from_secs(delay as u64)).await;
                }
            }
        }

        Ok(())
    }

    /// Inicia la recepción de mensajes y maneja la reconexión si se pierde la conexión
    async fn iniciar_recepcion_con_reconexion(
        mut reader: ReadHalf<TcpStream>,
        direccion: String,
        _sender: Addr<RiderSender>,
        rider: Addr<Rider>,
    ) {
        loop {
            match recibir_mensaje(&mut reader).await {
                Ok(MensajeRecibido::SolicitudDeIdentificacion(msg)) => {
                    // println!("[RiderReceiverLoop] Recibi solicitud de identificacion");
                    rider.do_send(EnviarIdentificacion {
                        user_ip: msg.ip_user,
                        ip_coordinador: msg.ip_coordinador,
                        user_id: "".to_string(),
                        x: 0,
                        y: 0,
                    });
                }

                Ok(MensajeRecibido::NuevaOrden(msg)) => {
                    // println!("[RiderReceiverLoop] Nueva orden: {}", msg.order_id);
                    rider.do_send(NuevaOrden {
                        order_id: msg.order_id,
                    });
                }

                Ok(MensajeRecibido::OrdenTomada(msg)) => {
                    // println!("[RiderReceiverLoop] Gané la orden: {}", msg.order_id);
                    rider.do_send(OrdenAEntregar {
                        order_id: msg.order_id,
                        x_resto: msg.x_resto,
                        y_resto: msg.y_resto,
                        x_dest: msg.x_dest,
                        y_dest: msg.y_dest,
                    });
                }

                Ok(MensajeRecibido::OrdenCancelada(_msg)) => {
                    // println!("[RiderReceiverLoop] Se cancela la orden: {}", msg.order_id);
                    rider.do_send(OrdenCancelada {});
                }

                Ok(MensajeRecibido::OrdenTomadaPor(_msg)) => {
                    // println!("[RiderReceiverLoop] Perdí la orden: {}", msg.order_id);
                }
                Ok(MensajeRecibido::Ping(_msg)) => {
                    // println!("[RiderReceiverLoop] Recibi ping");
                }

                Ok(m) => {
                    println!("[RiderReceiverLoop] Mensaje no manejado: {:?}", m);
                }

                Err(e) => {
                    match e.kind() {
                        ErrorKind::UnexpectedEof
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::BrokenPipe => {
                            println!(
                                "[RiderReceiverLoop] Coordinador desconectado: {}",
                                direccion
                            );
                        }
                        _ => {
                            println!("[RiderReceiverLoop] Error leyendo: {}", e);
                        }
                    }

                    // println!("[RiderReceiverLoop] Saliendo del loop para reconectar...");
                    break;
                }
            }
        }
    }

    /// Mantiene la conexión permanente con el coordinador, reintentando si se pierde
    async fn mantener_conexion_permanente(
        sender: Addr<RiderSender>,
        rider: Addr<Rider>,
        rider_id: String,
    ) {
        loop {
            if let Err(_e) =
                Self::conectar_al_coordinador(sender.clone(), rider.clone(), rider_id.clone()).await
            {
                // println!("[RiderListener] Error crítico: {}", e);
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            println!("[RiderListener] Reintentando conexión en 3 segundos...");
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }
}

impl Actor for RiderListener {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        let sender = self.sender.clone();
        let rider = self.rider.clone();
        let rider_id = self.rider_id.clone();
        // println!("[RiderListener] Iniciando listener con reconexión automática");

        actix::spawn(async move {
            Self::mantener_conexion_permanente(sender, rider, rider_id).await;
        });
    }
}
