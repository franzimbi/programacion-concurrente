use super::mensajes::*;
use super::pedidos_receiver::PedidosReceiver;
use crate::common::protocolo::{MensajeRecibido, recibir_mensaje};
use crate::restaurante::distribuidor_pedidos::DistribuidorPedidos;
use crate::restaurante::restaurant_sender::RestauranteSender;
use actix::{Actor, Addr, Context};
use std::io::ErrorKind;
use tokio::io::{ReadHalf, split};
use tokio::net::TcpListener;
use tokio::net::TcpStream;

pub struct RestauranteListener {
    pub direccion: String,
    pub pedidos_receiver: Addr<PedidosReceiver>,
    pub sender: Addr<RestauranteSender>,
}

impl RestauranteListener {
    pub fn new(
        direccion: String,
        pedidos_receiver: Addr<PedidosReceiver>,
        sender: Addr<RestauranteSender>,
    ) -> Self {
        Self {
            direccion,
            pedidos_receiver,
            sender,
        }
    }
}

impl Actor for RestauranteListener {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        let direccion = self.direccion.clone();
        let pedidos_receiver = self.pedidos_receiver.clone();
        let sender = self.sender.clone();

        tokio::spawn(async move {
            let listener = TcpListener::bind(&direccion).await.unwrap();
            // println!("[RestauranteListener] Escuchando en {}", direccion);

            loop {
                match listener.accept().await {
                    Ok((socket, addr_socket)) => {
                        let id_cliente = addr_socket.to_string();
                        let (read_half, write_half) = split(socket);

                        // Registrar conexión en el sender
                        sender.do_send(RegistrarConexion {
                            id: id_cliente.clone(),
                            writer: write_half,
                        });

                        // Spawn recibir loop
                        tokio::spawn(recibir_loop_comensal(
                            read_half,
                            id_cliente.clone(),
                            pedidos_receiver.clone(),
                            sender.clone(),
                        ));
                    }
                    Err(e) => eprintln!("Error aceptando conexión: {:?}", e),
                }
            }
        });
    }
}

pub async fn recibir_loop_comensal(
    mut reader: ReadHalf<TcpStream>,
    id_cliente: String,
    coordinador_pedidos: Addr<PedidosReceiver>,
    sender: Addr<RestauranteSender>,
) {
    loop {
        match recibir_mensaje(&mut reader).await {
            Ok(MensajeRecibido::SolicitudDisponibilidad(msg)) => {
                coordinador_pedidos.do_send(ValidarPedido {
                    id_pedido: msg.id_pedido,
                    communicator_addr: sender.clone(),
                    id_cliente: id_cliente.clone(),
                    request_id: msg.request_id,
                });
            }
            Ok(MensajeRecibido::ConfirmacionPedido(msg)) => {
                coordinador_pedidos.do_send(CrearNuevoPedido {
                    id_pedido: msg.id_pedido,
                    id_cliente: id_cliente.clone(),
                    communicator_addr: sender.clone(),
                    x_pedido: msg.x_pedido,
                    y_pedido: msg.y_pedido,
                    monto: msg.monto,
                });
            }
            Ok(MensajeRecibido::AbortarPedido(msg)) => {
                coordinador_pedidos.do_send(AbortarPedido {
                    id_pedido: msg.id_pedido,
                });
            }
            Ok(m) => {
                eprintln!(
                    "[RestauranteReceiverLoopComensal] Otro tipo de mensaje: {:?}",
                    m
                );
            }
            Err(e) => {
                match e.kind() {
                    ErrorKind::UnexpectedEof
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe => {
                        // println!(
                        //     "[RestauranteReceiverLoopComensal] Cliente desconectado: {}",
                        //     id_cliente
                        // );
                    }
                    _ => {
                        eprintln!(
                            "[RestauranteReceiverLoopComensal] Error leyendo de {}: {}",
                            id_cliente, e
                        );
                    }
                }

                // Notificar al sender para eliminar al cliente
                sender.do_send(DesconectarCliente {
                    id: id_cliente.clone(),
                });
                break;
            }
        }
    }
}

pub async fn recibir_loop_coordinador(
    mut reader: ReadHalf<TcpStream>,
    direccion: String,
    //coordinador: Addr<PedidosReceiver>,
    sender: Addr<RestauranteSender>,
    distribuidor: Addr<DistribuidorPedidos>,
) {
    loop {
        match recibir_mensaje(&mut reader).await {
            Ok(MensajeRecibido::ActualizacionEstado(msg)) => {
                sender.do_send(ActualizarEstadoPedido {
                    id_pedido: msg.id_pedido,
                    id_cliente: msg.id_cliente.clone(),
                    estado: msg.estado,
                });
            }
            Ok(MensajeRecibido::SolicitudDeIdentificacion(msg)) => {
                sender.do_send(EnviarIdentificacion {
                    ip_coordinador: msg.ip_coordinador,
                    ip_resto: msg.ip_user,
                });
            }
            Ok(MensajeRecibido::Ping(_msg)) => {
                // println!("[RiderReceiverLoop] Recibi ping");
            }
            Ok(m) => {
                eprintln!(
                    "[RestauranteReceiverLoopCoord] Otro tipo de mensaje del coordinador: {:?}",
                    m
                );
            }
            Err(e) => {
                match e.kind() {
                    ErrorKind::UnexpectedEof
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe => {
                        println!(
                            "[RestauranteReceiverLoopCoord] Coordinador desconectado: {}",
                            direccion
                        );
                    }
                    _ => {
                        eprintln!(
                            "[RestauranteReceiverLoopCoord] Error leyendo del coordinador {}: {}",
                            direccion, e
                        );
                    }
                }

                distribuidor.do_send(ConexionFallida);

                break;
            }
        }
    }
}
