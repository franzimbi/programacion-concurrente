use crate::common::protocolo::{
    AceptarOrdenMsg, ActualizarPosicionRiderMsg, IdentificacionMsg, PedidoEntregadoMsg,
    PedidoRetiradoMsg, TipoMensaje, enviar_mensaje,
};
use crate::repartidor::mensajes::{
    AceptarOrden, EnviarIdentificacion, PedidoEntregado, PedidoRetirado, PosicionActualizada,
    RegistrarConexion,
};
use actix::{Actor, Context, Handler};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::WriteHalf;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

/// Actor encargado de enviar mensajes del rider al coordinador.
/// Mantiene las conexiones abiertas y serializa los mensajes según el protocolo.
pub struct RiderSender {
    conexiones_coordinadores: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    rider_id: String,
}

impl Actor for RiderSender {
    type Context = Context<Self>;
}

impl RiderSender {
    pub fn new() -> Self {
        Self {
            conexiones_coordinadores: HashMap::new(),
            rider_id: "".to_string(),
        }
    }
}

impl Default for RiderSender {
    fn default() -> Self {
        Self::new()
    }
}

/// Maneja el registro de una nueva conexión con el coordinador
impl Handler<RegistrarConexion> for RiderSender {
    type Result = ();

    fn handle(&mut self, msg: RegistrarConexion, _ctx: &mut Self::Context) {
        // println!("[RestauranteSender] Registrada conexión de {}", msg.id);
        self.conexiones_coordinadores.insert(
            "127.0.0.1:9000".to_string(),
            Arc::new(Mutex::new(msg.writer)),
        );
    }
}

/// Maneja el envío de la identificación del rider al coordinador
impl Handler<EnviarIdentificacion> for RiderSender {
    type Result = ();

    fn handle(&mut self, msg: EnviarIdentificacion, _ctx: &mut Self::Context) {
        if let Some(writer_arc) = self.conexiones_coordinadores.get(&msg.ip_coordinador) {
            let writer_arc = writer_arc.clone();

            self.rider_id = msg.user_id;

            let mensaje = IdentificacionMsg {
                tipo: 0,
                ip: msg.user_ip,
                user_id: self.rider_id.clone(),
                x: msg.x,
                y: msg.y,
            };

            tokio::spawn(async move {
                let mut writer = writer_arc.lock().await;
                if let Err(e) =
                    enviar_mensaje(&mut *writer, TipoMensaje::Identificacion, &mensaje).await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            });
        }
    }
}

/// Maneja la aceptación de una orden por parte del rider
impl Handler<AceptarOrden> for RiderSender {
    type Result = ();

    fn handle(&mut self, msg: AceptarOrden, _ctx: &mut Self::Context) {
        if let Some(writer_arc) = self.conexiones_coordinadores.get("127.0.0.1:9000") {
            let writer_arc = writer_arc.clone();

            let mensaje = AceptarOrdenMsg {
                order_id: msg.order_id,
                rider_id: msg.rider_id.clone(),
            };

            tokio::spawn(async move {
                let mut writer = writer_arc.lock().await;
                if let Err(e) =
                    enviar_mensaje(&mut *writer, TipoMensaje::AceptarOrden, &mensaje).await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            });
        }
    }
}

/// Maneja la actualización de la posición del rider
impl Handler<PosicionActualizada> for RiderSender {
    type Result = ();

    fn handle(&mut self, msg: PosicionActualizada, _ctx: &mut Self::Context) {
        if let Some(writer_arc) = self.conexiones_coordinadores.get("127.0.0.1:9000") {
            let writer_arc = writer_arc.clone();

            let mensaje = ActualizarPosicionRiderMsg {
                rider_id: msg.rider_id,
                x: msg.x,
                y: msg.y,
            };

            tokio::spawn(async move {
                let mut writer = writer_arc.lock().await;
                if let Err(e) =
                    enviar_mensaje(&mut *writer, TipoMensaje::ActualizarPosicionRider, &mensaje)
                        .await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            });
        }
    }
}

/// Maneja el envío de mensaje de pedido entregado
impl Handler<PedidoEntregado> for RiderSender {
    type Result = ();

    fn handle(&mut self, msg: PedidoEntregado, _ctx: &mut Self::Context) {
        if let Some(writer_arc) = self.conexiones_coordinadores.get("127.0.0.1:9000") {
            let writer_arc = writer_arc.clone();

            let mensaje = PedidoEntregadoMsg {
                order_id: msg.order_id,
                rider_id: msg.rider_id,
            };

            tokio::spawn(async move {
                let mut writer = writer_arc.lock().await;
                if let Err(e) =
                    enviar_mensaje(&mut *writer, TipoMensaje::PedidoEntregado, &mensaje).await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            });
        }
    }
}

/// Maneja el envío de mensaje de pedido retirado
impl Handler<PedidoRetirado> for RiderSender {
    type Result = ();

    fn handle(&mut self, msg: PedidoRetirado, _ctx: &mut Self::Context) {
        if let Some(writer_arc) = self.conexiones_coordinadores.get("127.0.0.1:9000") {
            let writer_arc = writer_arc.clone();

            let mensaje = PedidoRetiradoMsg {
                order_id: msg.order_id,
                rider_id: msg.rider_id,
            };

            tokio::spawn(async move {
                let mut writer = writer_arc.lock().await;
                if let Err(e) =
                    enviar_mensaje(&mut *writer, TipoMensaje::PedidoRetirado, &mensaje).await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            });
        }
    }
}
