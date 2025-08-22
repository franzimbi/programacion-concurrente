use super::cliente::Comensal;
use super::mensajes::{
    ActualizarEstadoPedido, ConectarARestaurante, ConfirmarConRestaurantePedido,
    ConfirmarConexionEstablecida, EnviarAbortarPedido, FinalizarPedidoConRestaurante,
    ValidarConRestaurantePedido,
};
use crate::common::protocolo::*;
use actix::prelude::*;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::Arc;
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::spawn;
use tokio::sync::{Mutex, oneshot};
use uuid::Uuid;

/// actor que maneja la comunicacion entre el comensal y el restaurante
pub struct ComensalCommunicator {
    /// conexion tcp con el restaurante
    conexion: Arc<Mutex<Option<WriteHalf<TcpStream>>>>,
    comensal: Addr<Comensal>,
    /// mapa de solicitudes pendientes de respuesta
    pending_requests: Arc<Mutex<HashMap<Uuid, oneshot::Sender<bool>>>>,
}

impl ComensalCommunicator {
    pub fn new(comensal: Addr<Comensal>) -> Self {
        Self {
            conexion: Arc::new(Mutex::new(None)),
            comensal,
            pending_requests: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl Actor for ComensalCommunicator {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        // println!("[comensalCommunicator] llamado a started");
    }
}

/// maneja la solicitud de conexion con un restaurante
impl Handler<ConectarARestaurante> for ComensalCommunicator {
    type Result = ();

    fn handle(&mut self, msg: ConectarARestaurante, ctx: &mut Self::Context) {
        let direccion = msg.direccion.clone();
        let id_restaurante = msg.id_restaurante;
        // println!(
        //     "[ComensalCommunicator] Solicitando conexión con {}",
        //     direccion
        // );

        let comensal = self.comensal.clone();
        let comensal_addr = self.comensal.clone();
        let comensal_addr_clone = self.comensal.clone();
        let pending_requests = self.pending_requests.clone();
        let conexion_arc = self.conexion.clone();

        ctx.spawn(
            actix::fut::wrap_future(async move {
                match TcpStream::connect(&direccion).await {
                    Ok(stream) => {
                        // println!("[ComensalCommunicator] Conectado con {}", direccion);
                        let (reader, writer) = tokio::io::split(stream);

                        // Lanzar tarea de recepción de mensajes
                        tokio::spawn(recibir_loop(
                            reader,
                            pending_requests.clone(),
                            comensal_addr,
                        ));

                        // Guardar el writer en la conexión compartida
                        let mut guard = conexion_arc.lock().await;
                        *guard = Some(writer);

                        Some(())
                    }
                    Err(e) => {
                        eprintln!(
                            "[ComensalCommunicator] Falló conexión a {}: {}",
                            direccion, e
                        );
                        comensal_addr_clone.do_send(FinalizarPedidoConRestaurante {});
                        None
                    }
                }
            })
            .map(move |res, _act: &mut Self, _ctx| {
                if res.is_some() {
                    comensal.do_send(ConfirmarConexionEstablecida { id_restaurante });
                }
            }),
        );
    }
}

/// procesa mensajes recibidos del restaurante y los envia al comensal
async fn recibir_loop(
    mut reader: ReadHalf<TcpStream>,
    pending_requests: Arc<Mutex<HashMap<Uuid, oneshot::Sender<bool>>>>,
    comensal: Addr<Comensal>,
) {
    loop {
        match recibir_mensaje(&mut reader).await {
            Ok(MensajeRecibido::ActualizacionEstado(msg)) => {
                comensal.do_send(ActualizarEstadoPedido {
                    estado: msg.estado,
                    id_pedido: msg.id_pedido,
                })
            }
            Ok(MensajeRecibido::RespuestaDisponibilidad(msg)) => {
                let request_id = msg.request_id;
                let respuesta = msg.respuesta;

                let mut pending = pending_requests.lock().await;
                if let Some(tx) = pending.remove(&request_id) {
                    let _ = tx.send(respuesta);
                } else {
                    eprintln!(
                        "Respuesta con request_id {} sin solicitante activo",
                        request_id
                    );
                }
            }
            Ok(mensaje) => {
                eprintln!("[ComensalCommunicator] Otro tipo de mensaje: {:?}", mensaje);
            }
            Err(e) => {
                match e.kind() {
                    ErrorKind::UnexpectedEof
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe => {
                        println!("[ComensalCommunicator] Restaurante desconectado");
                    }
                    _ => {
                        eprintln!(
                            "[ComensalCommunicator] Error leyendo del restaurante: {}",
                            e
                        );
                    }
                }

                comensal.do_send(FinalizarPedidoConRestaurante {});
                break;
            }
        }
    }
}

/// envia confirmacion de pedido al restaurante
impl Handler<ConfirmarConRestaurantePedido> for ComensalCommunicator {
    type Result = ();

    fn handle(
        &mut self,
        msg: ConfirmarConRestaurantePedido,
        _: &mut Self::Context,
    ) -> Self::Result {
        println!(
            "haciendo pedido #{} al restaurante {}",
            msg.id_pedido, msg.restaurante
        );

        let conexion_arc = self.conexion.clone();
        let restaurante = msg.restaurante.clone();
        let pedido = msg.pedido.clone();

        spawn(async move {
            let mut guard = conexion_arc.lock().await;

            if let Some(write_half) = guard.as_mut() {
                // println!(
                //     "Enviando pedido a restaurante: {}",
                //     msg.restaurante.clone()
                // );
                let msg = ConfirmacionPedidoClienteMsg {
                    nombre: restaurante,
                    id_pedido: pedido.id,
                    x_pedido: pedido.x,
                    y_pedido: pedido.y,
                    monto: pedido.monto,
                };

                if let Err(e) =
                    enviar_mensaje(write_half, TipoMensaje::ConfirmacionPedido, &msg).await
                {
                    eprintln!("[ComensalCommunicator] Error enviando mensaje: {}", e);
                }
            } else {
                eprintln!("[ComensalCommunicator] No hay conexión activa para enviar mensaje");
            }
        });
    }
}

/// valida disponibilidad del restaurante para aceptar un pedido
impl Handler<ValidarConRestaurantePedido> for ComensalCommunicator {
    type Result = ResponseFuture<bool>;

    fn handle(&mut self, msg: ValidarConRestaurantePedido, _: &mut Self::Context) -> Self::Result {
        let conexion_arc = self.conexion.clone();
        let pending_requests = self.pending_requests.clone();
        let request_id = Uuid::new_v4();

        // Crear canal oneshot para la respuesta
        let (tx, rx) = oneshot::channel();

        let solicitud = SolicitudDisponibilidadPedirMsg {
            id_pedido: msg.id_pedido,
            nombre: msg.nombre,
            request_id,
        };

        let fut = async move {
            // Guardar el sender en la tabla para que recibir_loop pueda completar el futuro
            pending_requests.lock().await.insert(request_id, tx);

            // Lock y chequeo de conexión
            let mut guard = conexion_arc.lock().await;

            match guard.as_mut() {
                Some(write_half) => {
                    if let Err(e) =
                        enviar_mensaje(write_half, TipoMensaje::SolicitudDisponibilidad, &solicitud)
                            .await
                    {
                        eprintln!("[ComensalCommunicator] Error enviando mensaje: {}", e);
                        return false;
                    }
                }
                None => {
                    eprintln!("[ComensalCommunicator] No hay conexión activa para enviar mensaje");
                    return false;
                }
            }

            // Esperar respuesta por oneshot
            rx.await.unwrap_or_else(|_| {
                eprintln!("Canal oneshot cerrado sin respuesta");
                false
            })
        };

        Box::pin(fut)
    }
}

/// envia mensaje de abortado de pedido al restaurante
impl Handler<EnviarAbortarPedido> for ComensalCommunicator {
    type Result = ();

    fn handle(&mut self, msg: EnviarAbortarPedido, _: &mut Self::Context) -> Self::Result {
        println!("Abort id pedido #{}", msg.id_pedido);

        let conexion_arc = self.conexion.clone();
        let id_pedido = msg.id_pedido;

        spawn(async move {
            let mut guard = conexion_arc.lock().await;

            if let Some(write_half) = guard.as_mut() {
                let msg = AbortarPedidoMsg { id_pedido };

                println!("Enviando ABORT del Pedido");

                if let Err(e) = enviar_mensaje(write_half, TipoMensaje::AbortarPedido, &msg).await {
                    eprintln!("[ComensalCommunicator] Error enviando mensaje: {}", e);
                }
            } else {
                eprintln!("[ComensalCommunicator] No hay conexión activa para enviar mensaje");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[actix::test]
    async fn test_new_communicator_structure() {
        let mock_comensal = Comensal::new(1, 0, 0, 1000).start();
        let communicator = ComensalCommunicator::new(mock_comensal);

        // Verificar que la estructura se inicializa correctamente
        assert!(std::ptr::addr_of!(communicator.conexion).is_aligned());
        assert!(std::ptr::addr_of!(communicator.pending_requests).is_aligned());
    }

    #[actix::test]
    async fn test_pending_requests_inicialmente_vacio() {
        let mock_comensal = Comensal::new(1, 0, 0, 1000).start();
        let communicator = ComensalCommunicator::new(mock_comensal);

        let pending = communicator.pending_requests.lock().await;
        assert!(pending.is_empty());
    }
}
