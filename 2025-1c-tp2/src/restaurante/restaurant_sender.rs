use super::mensajes::*;
use crate::common::protocolo::*;
use crate::restaurante::distribuidor_pedidos::DistribuidorPedidos;
use crate::restaurante::pedidos_receiver::PedidosReceiver;
use crate::restaurante::restaurante_listener::recibir_loop_coordinador;
use actix::fut::{ActorFutureExt, wrap_future};
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::WriteHalf;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

pub struct RestauranteSender {
    conexiones_comensales: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    conexiones_coordinadores: Arc<Mutex<Option<WriteHalf<TcpStream>>>>,
    //ip_user: String,
    addr_distribuidor: Option<Addr<DistribuidorPedidos>>,
    id_nombre: String,
    addr_pedidos_receiver: Option<Addr<PedidosReceiver>>,
}

impl RestauranteSender {
    pub fn new(id_nombre: String) -> Self {
        Self {
            conexiones_comensales: HashMap::new(),
            conexiones_coordinadores: Arc::new(Mutex::new(None)),
            //ip_user: "".to_string(),
            addr_distribuidor: None,
            id_nombre,
            addr_pedidos_receiver: None,
        }
    }
}

impl Actor for RestauranteSender {
    type Context = Context<Self>;
}

impl Handler<RegistrarConexion> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: RegistrarConexion, _ctx: &mut Self::Context) {
        // println!("Registrada conexión de {}", msg.id);
        self.conexiones_comensales
            .insert(msg.id, Arc::new(Mutex::new(msg.writer)));
    }
}

impl Handler<ComunicarDireccionDistrbuidor> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: ComunicarDireccionDistrbuidor, _ctx: &mut Self::Context) {
        self.addr_distribuidor = Option::from(msg.direccion.clone());
    }
}

impl Handler<ComunicarDireccionPedidosReceiver> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: ComunicarDireccionPedidosReceiver, _ctx: &mut Self::Context) {
        self.addr_pedidos_receiver = Option::from(msg.direccion.clone());
    }
}

impl Handler<ResponderSolicitudPedir> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: ResponderSolicitudPedir, _ctx: &mut Self::Context) {
        if let Some(writer_arc) = self.conexiones_comensales.get(&msg.id_cliente) {
            let writer_arc = writer_arc.clone();
            let mensaje = RespuestaDisponibilidadPedirMsg {
                respuesta: msg.respuesta,
                id_pedido: msg.id_pedido,
                request_id: msg.request_id,
            };

            tokio::spawn(async move {
                let mut writer = writer_arc.lock().await;
                if let Err(e) =
                    enviar_mensaje(&mut *writer, TipoMensaje::RespuestaDisponibilidad, &mensaje)
                        .await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            });
        }
    }
}

impl Handler<ActualizarEstadoPedido> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: ActualizarEstadoPedido, _ctx: &mut Self::Context) {
        eprintln!(
            "Actualizando estado del pedido {}, estado:{:?}",
            msg.id_pedido,
            msg.estado.clone()
        );
        self.addr_distribuidor
            .clone()
            .unwrap()
            .do_send(ActualizarEstadoPedido {
                id_pedido: msg.id_pedido,
                id_cliente: msg.id_cliente.clone(),
                estado: msg.estado.clone(),
            });
        if let Some(writer_arc) = self.conexiones_comensales.get(&msg.id_cliente) {
            let writer_arc = writer_arc.clone();
            let mensaje = ActualizacionEstadoPedidoMsg {
                id_pedido: msg.id_pedido,
                id_cliente: msg.id_cliente.clone(),
                estado: msg.estado.clone(),
            };

            tokio::spawn(async move {
                let mut writer = writer_arc.lock().await;
                if let Err(e) =
                    enviar_mensaje(&mut *writer, TipoMensaje::ActualizacionEstado, &mensaje).await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            });
        }
    }
}

impl Handler<ConectarACoordinador> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: ConectarACoordinador, ctx: &mut Self::Context) {
        let direccion_clone = msg.direccion.clone();
        let sender_addr = ctx.address();
        let addr_distribuidor = msg.distribuidor_addr.clone();

        let conexion_mutex_clone = Arc::clone(&self.conexiones_coordinadores);

        ctx.spawn(
            wrap_future(async move {
                match TcpStream::connect(&direccion_clone).await {
                    Ok(stream) => {
                        println!("Conectado con {}", direccion_clone);
                        let (reader, writer) = tokio::io::split(stream);

                        // Lanzar tarea de recepción de mensajes
                        tokio::spawn(recibir_loop_coordinador(
                            reader,
                            direccion_clone.clone(),
                            sender_addr,
                            addr_distribuidor,
                        ));

                        // Guardar el writer en el Mutex<Option<...>>
                        let mut guard = conexion_mutex_clone.lock().await;
                        *guard = Some(writer);
                    }
                    Err(e) => {
                        eprintln!(
                            "[RestauranteSender] Falló conexión a {}: {}",
                            direccion_clone, e
                        );
                        msg.distribuidor_addr.do_send(ConexionFallida);
                    }
                }
            })
            .map(|_, _act: &mut RestauranteSender, _ctx| {}),
        );
    }
}

impl Handler<SolicitarRepartidor> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: SolicitarRepartidor, _ctx: &mut Self::Context) {
        let writer_arc = Arc::clone(&self.conexiones_coordinadores);
        let (x_restaurante, y_restaurante) = msg.restaurante_info.ubicacion;
        let mensaje = SolicitarRepartidorPedidoMsg {
            ip_user: self.id_nombre.clone(),
            id_pedido: msg.pedido.id,
            x_pedido: msg.pedido.x,
            y_pedido: msg.pedido.y,
            x_restaurante,
            y_restaurante,
            id_cliente: msg.id_cliente.clone(),
        };

        tokio::spawn(async move {
            let mut guard = writer_arc.lock().await;

            if let Some(ref mut writer) = *guard {
                if let Err(e) =
                    enviar_mensaje(writer, TipoMensaje::SolicitarRepartidorPedido, &mensaje).await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            } else {
                eprintln!("[RestauranteSender] No hay conexión activa con el coordinador");
            }
        });
    }
}

impl Handler<DesconectarCliente> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: DesconectarCliente, ctx: &mut Self::Context) {
        let addr = ctx.address();

        addr.do_send(ComunicarDesconexionCliente {
            id_cliente: msg.id.clone(),
        });

        // println!("[RestauranteSender] Cliente desconectado: {}", msg.id);
    }
}
impl Handler<EnviarIdentificacion> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: EnviarIdentificacion, _ctx: &mut Self::Context) {
        let writer_arc = Arc::clone(&self.conexiones_coordinadores);
        let mensaje = IdentificacionMsg {
            tipo: 1,
            ip: msg.ip_resto.clone(),
            x: 0,
            y: 0,
            user_id: self.id_nombre.clone(),
        };

        tokio::spawn(async move {
            let mut guard = writer_arc.lock().await;

            if let Some(ref mut writer) = *guard {
                if let Err(e) = enviar_mensaje(writer, TipoMensaje::Identificacion, &mensaje).await
                {
                    eprintln!("Error enviando mensaje: {}", e);
                }
            } else {
                eprintln!(
                    "[RestauranteSender] No hay conexión con el coordinador para enviar identificación"
                );
            }
        });
    }
}

impl Handler<ComunicarDesconexionCliente> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: ComunicarDesconexionCliente, ctx: &mut Self::Context) {
        let writer_arc = Arc::clone(&self.conexiones_coordinadores);
        let addr_pedidos = self.addr_pedidos_receiver.clone();
        let id_cliente = msg.id_cliente.clone();
        let sender_addr = ctx.address();

        tokio::spawn(async move {
            let order_id = match addr_pedidos {
                Some(addr) => {
                    match addr
                        .send(ObtenerIdPedidoDeCliente {
                            id_cliente: id_cliente.clone(),
                        })
                        .await
                    {
                        Ok(Some(id)) => id,
                        Ok(None) => {
                            // eprintln!(
                            //     "[RestauranteSender] No se encontró pedido del cliente {}",
                            //     id_cliente
                            // );
                            return;
                        }
                        Err(e) => {
                            eprintln!("[RestauranteSender] Error al obtener ID del pedido: {}", e);
                            return;
                        }
                    }
                }
                None => {
                    eprintln!("[RestauranteSender] addr_pedidos_receiver no inicializado");
                    return;
                }
            };

            let mensaje = OrdenCanceladaMsg {
                order_id: order_id.to_string(),
            };

            {
                let mut guard = writer_arc.lock().await;
                if let Some(ref mut writer) = *guard {
                    if let Err(e) =
                        enviar_mensaje(writer, TipoMensaje::OrdenCancelada, &mensaje).await
                    {
                        eprintln!("Error enviando mensaje: {}", e);
                    }
                } else {
                    eprintln!("[RestauranteSender] No hay conexión activa con el coordinador");
                }
            }

            // Enviamos mensaje al RestauranteSender para eliminar y destruir
            sender_addr.do_send(FinalizarDesconexionCliente {
                id_cliente,
                id_pedido: order_id,
            });
        });
    }
}

impl Handler<FinalizarDesconexionCliente> for RestauranteSender {
    type Result = ();

    fn handle(&mut self, msg: FinalizarDesconexionCliente, _ctx: &mut Self::Context) {
        // Eliminar del hashmap
        self.conexiones_comensales.remove(&msg.id_cliente);

        if let Some(ref coordinador) = self.addr_pedidos_receiver {
            coordinador.do_send(DestruirPedido {
                id_cliente: msg.id_cliente.clone(),
            });
        }

        // println!(
        //     "Finalizó desconexión del cliente {}, pedido {} eliminado",
        //     msg.id_cliente, msg.id_pedido
        // );
    }
}
