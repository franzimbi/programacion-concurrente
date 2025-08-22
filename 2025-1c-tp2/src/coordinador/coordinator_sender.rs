use super::mensajes::*;
use crate::common::protocolo::TipoMensaje::NuevaOrden;
use crate::common::protocolo::{
    ActualizacionEstadoPedidoMsg, EstadoPedido, NuevaOrdenMsg, OrdenCanceladaMsg, OrdenTomadaMsg,
    OrdenTomadaPorMsg, PingMsg, SolicitudDeIndentificacionMsg, TipoMensaje, enviar_mensaje,
};
use crate::coordinador::coordinator_listener::{
    BackupMessage, BackupOrdenCompleta, BullyCoordinator,
};
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::WriteHalf;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

const RADIUS: f64 = 50.0;

#[derive(Clone)]
pub struct Riderinfo {
    #[allow(dead_code)]
    id: String,
    #[warn(dead_code)]
    x: i64,
    y: i64,
}

#[derive(Clone, Debug)]
pub enum TipoCliente {
    Rider = 0,
    Restaurante = 1,
}

impl TipoCliente {
    pub fn from_usize(n: usize) -> Option<TipoCliente> {
        match n {
            0 => Some(TipoCliente::Rider),
            1 => Some(TipoCliente::Restaurante),
            _ => None,
        }
    }
}

impl Riderinfo {
    pub fn new(id: String, x: i64, y: i64) -> Self {
        Self { id, x, y }
    }
}

pub struct CoordinatorSender {
    conexiones_entrantes: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    conexiones_riders: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    conexiones_restaurantes: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    riders: Arc<Mutex<HashMap<String, Riderinfo>>>,
    orders: Arc<Mutex<HashMap<String, Order>>>,
    lider: bool,
    bully_coordinator: Option<Addr<BullyCoordinator>>,
}

impl Default for CoordinatorSender {
    fn default() -> Self {
        Self::new()
    }
}

impl Actor for CoordinatorSender {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        let intervalo_reenvio = std::time::Duration::from_secs(10);
        let intervalo_verificacion = std::time::Duration::from_secs(15);

        let orders_arc = Arc::clone(&self.orders);
        let riders_arc = Arc::clone(&self.riders);

        ctx.run_interval(intervalo_reenvio, move |actor, _ctx| {
            let orders_arc = Arc::clone(&orders_arc);
            let riders_arc = Arc::clone(&riders_arc);

            let conexiones_riders = actor.conexiones_riders.clone();

            if actor.lider {
                tokio::spawn(async move {
                    Self::reenviar_pedidos_pendientes_static(
                        orders_arc,
                        riders_arc,
                        conexiones_riders,
                    )
                    .await;
                });
            }
        });

        let orders_arc_verificacion = Arc::clone(&self.orders);
        ctx.run_interval(intervalo_verificacion, move |actor, _ctx| {
            let orders_arc = Arc::clone(&orders_arc_verificacion);
            let conexiones_riders = actor.conexiones_riders.clone();
            let conexiones_restaurantes = actor.conexiones_restaurantes.clone();

            if actor.lider {
                tokio::spawn(async move {
                    Self::verificar_conexiones_ordenes_en_curso(
                        orders_arc,
                        conexiones_riders,
                        conexiones_restaurantes,
                    )
                    .await;
                });
            }
        });
    }
}

impl CoordinatorSender {
    pub fn new() -> Self {
        Self {
            conexiones_entrantes: HashMap::new(),
            conexiones_riders: HashMap::new(),
            conexiones_restaurantes: HashMap::new(),
            riders: Arc::new(Mutex::new(HashMap::new())),
            orders: Arc::new(Mutex::new(HashMap::new())),
            lider: false,
            bully_coordinator: None,
        }
    }

    pub fn set_bully_coordinator(&mut self, bully_addr: Addr<BullyCoordinator>) {
        self.bully_coordinator = Some(bully_addr);
    }

    async fn activar_backup(
        &self,
        order_id: String,
        rider_id: String,
        estado: EstadoPedido,
        es_lider: bool,
    ) {
        if let Some(ref bully_addr) = self.bully_coordinator {
            if es_lider {
                let timestamp = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs();

                let backup_data = BackupMessage::EstadoPedido {
                    order_id,
                    rider_id,
                    estado,
                    timestamp,
                };

                bully_addr.do_send(EnviarBackupAPeers { backup_data });
            } //else {
            //     println!("[CoordinatorSender] No soy líder, no envío backup de estado");
            // }
        }
    }

    pub async fn esta_en_el_radio(&self, ip: String, order_x: i64, order_y: i64) -> bool {
        let riders_guard = self.riders.lock().await;
        if let Some(rider) = riders_guard.get(&ip) {
            Self::calcular_distancia_en_radio(rider.x, rider.y, order_x, order_y)
        } else {
            false
        }
    }

    fn calcular_distancia_en_radio(rider_x: i64, rider_y: i64, dest_x: i64, dest_y: i64) -> bool {
        let dx = (rider_x - dest_x) as f64;
        let dy = (rider_y - dest_y) as f64;
        let distance = (dx * dx + dy * dy).sqrt();

        distance <= RADIUS
    }

    async fn obtener_riders_en_radio(
        riders_data: &HashMap<String, Riderinfo>,
        conexiones_riders: &HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
        dest_x: i64,
        dest_y: i64,
    ) -> Vec<(String, Arc<Mutex<WriteHalf<TcpStream>>>)> {
        let mut riders_en_radio = Vec::new();

        for (rider_id, writer_arc) in conexiones_riders.iter() {
            if let Some(rider_info) = riders_data.get(rider_id) {
                if Self::calcular_distancia_en_radio(rider_info.x, rider_info.y, dest_x, dest_y) {
                    riders_en_radio.push((rider_id.clone(), Arc::clone(writer_arc)));
                }
            } //else {
            // println!(
            //     "[CoordinatorSender] Rider {} no encontrado en riders_data",
            //     rider_id
            // );
            // }
        }

        riders_en_radio
    }

    async fn verificar_conexiones_ordenes_en_curso(
        orders_arc: Arc<Mutex<HashMap<String, Order>>>,
        conexiones_riders: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
        conexiones_restaurantes: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    ) {
        let orders_to_verify = {
            let orders_guard = orders_arc.lock().await;
            let active_orders: Vec<_> = orders_guard
                .iter()
                .filter(|(_, order)| {
                    matches!(
                        order.status,
                        OrderStatus::PendingAcceptance
                            | OrderStatus::Accepted { .. }
                            | OrderStatus::EnRouteToRestaurant { .. }
                            | OrderStatus::Rejected { .. }
                    )
                })
                .map(|(_, order)| {
                    let rider_id = match &order.status {
                        OrderStatus::Accepted { rider_id } => Some(rider_id.clone()),
                        OrderStatus::EnRouteToRestaurant { rider_id } => Some(rider_id.clone()),
                        OrderStatus::Rejected { rider_id } => Some(rider_id.clone()),
                        _ => None,
                    };

                    (
                        order.id_pedido.clone(),
                        order.ip_restaurante.clone(),
                        rider_id,
                        order.status.clone(),
                    )
                })
                .collect();

            active_orders
        };

        for (order_id, ip_restaurante, rider_id_opt, status) in orders_to_verify {
            // println!(
            //     "Verificando orden {} - Estado: {:?} - Restaurante: {} - Rider: {:?}",
            //     order_id, status, ip_restaurante, rider_id_opt
            // );

            if matches!(status, OrderStatus::Rejected { .. }) {
                // println!(
                //     "Orden {} rechazada, notificando a rider y eliminando",
                //     order_id
                // );

                {
                    let mut orders_guard = orders_arc.lock().await;
                    orders_guard.remove(&order_id);
                }

                if let Some(rider_id) = rider_id_opt {
                    if let Some(rider_writer_arc) = conexiones_riders.get(&rider_id) {
                        let rider_writer_arc = Arc::clone(rider_writer_arc);
                        let order_id_clone = order_id.clone();
                        let _rider_id_clone = rider_id.clone();

                        tokio::spawn(async move {
                            if let Ok(mut rider_writer) = rider_writer_arc.try_lock() {
                                let cancelacion_msg = OrdenCanceladaMsg {
                                    order_id: order_id_clone.clone(),
                                };

                                let _ = enviar_mensaje(
                                    &mut *rider_writer,
                                    TipoMensaje::OrdenCancelada,
                                    &cancelacion_msg,
                                )
                                .await;
                            }
                        });
                    }
                }
                continue;
            }

            if let Some(restaurante_writer_arc) = conexiones_restaurantes.get(&ip_restaurante) {
                let restaurante_writer_arc = Arc::clone(restaurante_writer_arc);
                let order_id_clone = order_id.clone();
                let ip_restaurante_clone = ip_restaurante.clone();
                let rider_id_for_notification = rider_id_opt.clone();
                let orders_arc_clone = Arc::clone(&orders_arc);
                let conexiones_riders_clone = conexiones_riders.clone();

                tokio::spawn(async move {
                    if let Ok(mut writer) = restaurante_writer_arc.try_lock() {
                        let ping_msg = PingMsg {
                            order_id: order_id_clone.clone(),
                        };

                        if let Err(_e) =
                            enviar_mensaje(&mut *writer, TipoMensaje::Ping, &ping_msg).await
                        {
                            eprintln!(
                                "restaurante {} DESCONECTADO para orden {}",
                                ip_restaurante_clone, order_id_clone
                            );

                            {
                                let mut orders_guard = orders_arc_clone.lock().await;
                                orders_guard.remove(&order_id_clone);
                                // println!(
                                //     "[CoordinatorSender] Orden {} eliminada por restaurante desconectado",
                                //     order_id_clone
                                // );
                            }

                            if let Some(rider_id) = rider_id_for_notification {
                                if let Some(rider_writer_arc) =
                                    conexiones_riders_clone.get(&rider_id)
                                {
                                    let rider_writer_arc = Arc::clone(rider_writer_arc);
                                    tokio::spawn(async move {
                                        if let Ok(mut rider_writer) = rider_writer_arc.try_lock() {
                                            let cancelacion_msg = OrdenCanceladaMsg {
                                                order_id: order_id_clone.clone(),
                                            };

                                            if let Err(e) = enviar_mensaje(
                                                &mut *rider_writer,
                                                TipoMensaje::OrdenCancelada,
                                                &cancelacion_msg,
                                            )
                                            .await
                                            {
                                                eprintln!(
                                                    "[CoordinatorSender] Error notificando cancelación a rider {}: {}",
                                                    rider_id, e
                                                );
                                            } //else {
                                            //     println!(
                                            //         "[CoordinatorSender] Rider {} notificado de cancelación por restaurante desconectado",
                                            //         rider_id
                                            //     );
                                            // }
                                        }
                                    });
                                }
                            }
                        } else {
                            // println!(
                            //     "[CoordinatorSender] Restaurante {} responde para orden {}",
                            //     ip_restaurante_clone, order_id_clone
                            // );
                        }
                    } else {
                        // println!(
                        //     "[CoordinatorSender] No se pudo obtener lock del writer del restaurante {} para orden {}",
                        //     ip_restaurante_clone, order_id_clone
                        // );
                    }
                });
            } else {
                println!(
                    "RESTAURANTE {} NO ENCONTRADO en conexiones para orden {}",
                    ip_restaurante, order_id
                );
            }

            if let Some(rider_id) = rider_id_opt {
                if let Some(rider_writer_arc) = conexiones_riders.get(&rider_id) {
                    let rider_writer_arc = Arc::clone(rider_writer_arc);
                    let order_id_clone = order_id.clone();
                    let rider_id_clone = rider_id.clone();
                    let ip_restaurante_clone = ip_restaurante.clone();
                    let orders_arc_clone = Arc::clone(&orders_arc);
                    let conexiones_restaurantes_clone = conexiones_restaurantes.clone();

                    tokio::spawn(async move {
                        if let Ok(mut writer) = rider_writer_arc.try_lock() {
                            let ping_msg = PingMsg {
                                order_id: order_id_clone.clone(),
                            };

                            if let Err(_e) =
                                enviar_mensaje(&mut *writer, TipoMensaje::Ping, &ping_msg).await
                            {
                                eprintln!(
                                    "[CoordinatorSender] RIDER {} DESCONECTADO para orden {}",
                                    rider_id_clone, order_id_clone
                                );

                                let mut client_id = "".to_string();
                                {
                                    let mut orders_guard = orders_arc_clone.lock().await;
                                    if let Some(order) = orders_guard.get(&order_id_clone) {
                                        client_id = order.id_cliente.clone();
                                    }
                                    orders_guard.remove(&order_id_clone);
                                    println!(
                                        "[CoordinatorSender] Orden {} eliminada por rider desconectado",
                                        order_id_clone
                                    );
                                }

                                if let Some(restaurante_writer_arc) =
                                    conexiones_restaurantes_clone.get(&ip_restaurante_clone)
                                {
                                    let restaurante_writer_arc = Arc::clone(restaurante_writer_arc);
                                    tokio::spawn(async move {
                                        if let Ok(mut resto_writer) =
                                            restaurante_writer_arc.try_lock()
                                        {
                                            let cancelacion_msg = ActualizacionEstadoPedidoMsg {
                                                id_pedido: order_id_clone.parse().unwrap_or(0),
                                                id_cliente: client_id.clone(),
                                                estado: EstadoPedido::Fallido,
                                            };

                                            if let Err(e) = enviar_mensaje(
                                                &mut *resto_writer,
                                                TipoMensaje::ActualizacionEstado,
                                                &cancelacion_msg,
                                            )
                                            .await
                                            {
                                                eprintln!(
                                                    "[CoordinatorSender] Error notificando cancelación a restaurante {}: {}",
                                                    ip_restaurante_clone, e
                                                );
                                            } // else {
                                            //     println!(
                                            //         "[CoordinatorSender] Restaurante {} notificado de cancelación por rider desconectado",
                                            //         ip_restaurante_clone
                                            //     );
                                            // }
                                        }
                                    });
                                }
                            } else {
                                // println!(
                                //     "[CoordinatorSender] Rider {} responde para orden {}",
                                //     rider_id_clone, order_id_clone
                                // );
                            }
                        } //else {
                        //     println!(
                        //         "[CoordinatorSender] No se pudo obtener lock del writer del rider {} para orden {}",
                        //         rider_id_clone, order_id_clone
                        //     );
                        // }
                    });
                } else {
                    // println!(
                    //     "[CoordinatorSender] RIDER {} NO ENCONTRADO en conexiones para orden {}",
                    //     rider_id, order_id
                    // );
                }
            }
        }

        // println!("[CoordinatorSender] Verificación de conexiones completada");
    }

    async fn reenviar_pedidos_pendientes_static(
        orders_arc: Arc<Mutex<HashMap<String, Order>>>,
        riders_arc: Arc<Mutex<HashMap<String, Riderinfo>>>,
        conexiones_riders: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    ) {
        // println!(
        //     "[CoordinatorSender] Conexiones de riders disponibles: {}",
        //     conexiones_riders.len()
        // );

        let orders_to_process = {
            let orders_guard = orders_arc.lock().await;
            let pending_orders: Vec<_> = orders_guard
                .iter()
                .filter(|(_, order)| matches!(order.status, OrderStatus::PendingAcceptance))
                .map(|(_, order)| {
                    (
                        order.id_pedido.clone(),
                        (order.position_dest.0, order.position_dest.1),
                    )
                })
                .collect();

            // println!(
            //     "[CoordinatorSender] Órdenes pendientes encontradas: {}",
            //     pending_orders.len()
            // );
            pending_orders
        };

        let riders_data = {
            let riders_guard = riders_arc.lock().await;
            riders_guard.clone()
        };

        // println!(
        //     "[CoordinatorSender] Riders registrados: {}",
        //     riders_data.len()
        // );

        for (order_id, order_position_dest) in orders_to_process {
            // println!(
            //     "[CoordinatorSender] Procesando pedido: {} en posición ({}, {})",
            //     order_id, order_position_dest.0, order_position_dest.1
            // );

            let riders_en_radio = Self::obtener_riders_en_radio(
                &riders_data,
                &conexiones_riders,
                order_position_dest.0 as i64,
                order_position_dest.1 as i64,
            )
            .await;

            // println!(
            //     "[CoordinatorSender] Pedido {} enviado a {} riders en radio",
            //     order_id,
            //     riders_en_radio.len()
            // );

            for (rider_id, writer_arc) in riders_en_radio {
                let _rider_id_cloned = rider_id.clone();
                let order_id_clone = order_id.clone();

                let mensaje = NuevaOrdenMsg {
                    order_id: order_id_clone,
                    x: order_position_dest.0,
                    y: order_position_dest.1,
                };

                tokio::spawn(async move {
                    let mut writer = writer_arc.lock().await;
                    if let Err(_e) = enviar_mensaje(&mut *writer, NuevaOrden, &mensaje).await {
                        // eprintln!("Error enviando mensaje a rider {}: {}", rider_id_cloned, e);
                    } //else {
                    //     println!(
                    //         "[CoordinatorSender] Mensaje enviado exitosamente a rider {}",
                    //         rider_id_cloned
                    //     );
                    // }
                });
            }
        }
    }

    pub fn set_leader_mode(&mut self, is_leader: bool) {
        if is_leader {
            // println!("[CoordinatorSender] Activado como LÍDER - procesando pedidos");
            self.lider = true;
        } else {
            // println!("[CoordinatorSender] En modo FOLLOWER - pausando procesamiento");
            self.lider = false;
        }
    }
}

impl Handler<RegistrarConexion> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: RegistrarConexion, _ctx: &mut Self::Context) {
        // println!("[CoordinatorSender] Registrada conexión de {}", msg.id);
        self.conexiones_entrantes
            .insert(msg.id.clone(), Arc::new(Mutex::new(msg.writer)));

        if let Some(writer_arc) = self.conexiones_entrantes.get(&msg.id) {
            let writer_arc = writer_arc.clone();
            let mensaje = SolicitudDeIndentificacionMsg {
                ip_user: msg.id.clone(),
                ip_coordinador: "127.0.0.1:9000".to_string(),
            };

            tokio::spawn(async move {
                if let Ok(mut writer) = writer_arc.try_lock() {
                    if let Err(_e) = enviar_mensaje(
                        &mut *writer,
                        TipoMensaje::SolicitudDeIndentificacion,
                        &mensaje,
                    )
                    .await
                    {
                        // eprintln!("Error enviando mensaje: {}", e);
                    }
                }
            });
        }
    }
}

impl Handler<RegistrarIdentificacion> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: RegistrarIdentificacion, _ctx: &mut Self::Context) {
        if let Some(stream_writer_arc) = self.conexiones_entrantes.remove(&msg.ip.clone()) {
            if let Some(tipo_cliente) = TipoCliente::from_usize(msg.tipo) {
                match tipo_cliente {
                    TipoCliente::Rider => {
                        self.conexiones_riders
                            .insert(msg.user_id.clone(), stream_writer_arc);
                        // println!("Conexión '{}' movida a conexiones_riders.", msg.user_id);

                        let rider = Riderinfo {
                            id: msg.user_id.clone(),
                            x: msg.x,
                            y: msg.y,
                        };

                        let riders_arc = Arc::clone(&self.riders);
                        let rider_id = msg.user_id.clone();

                        tokio::spawn(async move {
                            let mut riders_guard = riders_arc.lock().await;
                            riders_guard.insert(rider_id, rider);
                        });
                    }
                    TipoCliente::Restaurante => {
                        self.conexiones_restaurantes
                            .insert(msg.user_id.clone(), stream_writer_arc);
                        // println!(
                        //     "Conexión '{}' movida a conexiones_restaurantes.",
                        //     msg.user_id.clone()
                        // );
                    }
                }
            }
        } else {
            eprintln!(
                "Conexión '{}' no encontrada en conexiones_entrantes para reorganizar.",
                msg.user_id.clone()
            );
        }
    }
}

impl Handler<AceptarOrdenRider> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: AceptarOrdenRider, _ctx: &mut Self::Context) {
        // println!(
        //     "[CoordinatorSender] Rider {} intenta aceptar la orden {}",
        //     msg.rider_id, msg.order_id
        // );

        let orders_arc = Arc::clone(&self.orders);
        let rider_connection = self.conexiones_riders.get(&msg.rider_id).cloned();
        let restaurante_connections = self.conexiones_restaurantes.clone();
        let msg_rider_id = msg.rider_id.clone();
        let msg_order_id = msg.order_id.clone();

        let bully_addr = self.bully_coordinator.clone();
        let soy_lider = self.lider;

        tokio::spawn(async move {
            let mut orders_guard = orders_arc.lock().await;

            if let Some(order) = orders_guard.get_mut(&msg_order_id) {
                match &order.status {
                    OrderStatus::PendingAcceptance => {
                        order.status = OrderStatus::Accepted {
                            rider_id: msg_rider_id.clone(),
                        };
                        // println!(
                        //     "[CoordinatorSender] Orden {} ASIGNADA a Rider {}.",
                        //     msg_order_id, msg_rider_id
                        // );

                        if let Some(ref bully_coordinator) = bully_addr {
                            if soy_lider {
                                let timestamp = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .unwrap()
                                    .as_secs();

                                let backup_data = BackupMessage::EstadoPedido {
                                    order_id: msg_order_id.clone(),
                                    rider_id: msg_rider_id.clone(),
                                    estado: EstadoPedido::Aceptado,
                                    timestamp,
                                };

                                bully_coordinator.do_send(EnviarBackupAPeers { backup_data });
                                // println!(
                                //     "[CoordinatorSender] Backup enviado para orden aceptada (SOY LÍDER)"
                                // );
                            } else {
                                // println!(
                                //     "[CoordinatorSender] No soy líder, no envío backup de aceptación"
                                // );
                            }
                        }

                        let mensaje_rider = OrdenTomadaMsg {
                            order_id: order.id_pedido.clone(),
                            x_resto: order.position_resto.0,
                            y_resto: order.position_resto.1,
                            x_dest: order.position_dest.0,
                            y_dest: order.position_dest.1,
                        };

                        let mensaje_resto = ActualizacionEstadoPedidoMsg {
                            id_pedido: order.id_pedido.clone().parse().unwrap_or(0),
                            id_cliente: order.id_cliente.clone(),
                            estado: EstadoPedido::Aceptado,
                        };

                        let ip_restaurante = order.ip_restaurante.clone();
                        drop(orders_guard);

                        if let Some(writer_arc) = rider_connection {
                            tokio::spawn(async move {
                                let mut writer = writer_arc.lock().await;
                                if let Err(e) = enviar_mensaje(
                                    &mut *writer,
                                    TipoMensaje::OrdenTomada,
                                    &mensaje_rider,
                                )
                                .await
                                {
                                    eprintln!(
                                        "Error enviando mensaje a rider {}: {}",
                                        msg_rider_id, e
                                    );
                                }
                            });
                        }

                        if let Some(restaurante_writer_arc) =
                            restaurante_connections.get(&ip_restaurante)
                        {
                            let restaurante_writer_arc = Arc::clone(restaurante_writer_arc);
                            let ip_restaurante_clone = ip_restaurante.clone();

                            tokio::spawn(async move {
                                let mut writer = restaurante_writer_arc.lock().await;
                                if let Err(e) = enviar_mensaje(
                                    &mut *writer,
                                    TipoMensaje::ActualizacionEstado,
                                    &mensaje_resto,
                                )
                                .await
                                {
                                    eprintln!(
                                        "Error enviando mensaje a restaurante {}: {}",
                                        ip_restaurante_clone, e
                                    );
                                } else {
                                    // println!(
                                    //     "[CoordinatorSender] Estado enviado exitosamente al restaurante {}",
                                    //     ip_restaurante_clone
                                    // );
                                }
                            });
                        }
                    }
                    _ => {
                        // println!(
                        //     "[CoordinatorSender] Orden {} no disponible para ser aceptada (estado actual: {:?}). Rider {} llegó tarde.",
                        //     msg_order_id, order.status, msg_rider_id
                        // );

                        let mensaje = OrdenTomadaPorMsg {
                            order_id: msg_order_id.clone(),
                            rider_id: "Otro Rider".to_string(),
                        };

                        drop(orders_guard);

                        if let Some(writer_arc) = rider_connection {
                            tokio::spawn(async move {
                                let mut writer = writer_arc.lock().await;
                                if let Err(e) = enviar_mensaje(
                                    &mut *writer,
                                    TipoMensaje::OrdenTomadaPor,
                                    &mensaje,
                                )
                                .await
                                {
                                    eprintln!(
                                        "Error enviando mensaje a rider {}: {}",
                                        msg_rider_id, e
                                    );
                                }
                            });
                        }
                    }
                }
            }
        });
    }
}

impl Clone for CoordinatorSender {
    fn clone(&self) -> Self {
        Self {
            conexiones_entrantes: self.conexiones_entrantes.clone(),
            conexiones_riders: self.conexiones_riders.clone(),
            conexiones_restaurantes: self.conexiones_restaurantes.clone(),
            riders: self.riders.clone(),
            orders: self.orders.clone(),
            lider: self.lider,
            bully_coordinator: self.bully_coordinator.clone(),
        }
    }
}

impl Handler<EnviarOrden> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: EnviarOrden, _ctx: &mut Self::Context) {
        println!("Llego pedido de  {}", msg.id_pedido);

        let order = Order {
            ip_restaurante: msg.ip_user.clone(),
            id_pedido: msg.id_pedido.to_string(),
            restaurant_id: msg.ip_user.to_string(),
            position_dest: (msg.x_pedido, msg.y_pedido),
            position_resto: (msg.x_restaurante, msg.y_restaurante),
            status: OrderStatus::PendingAcceptance,
            id_cliente: msg.id_cliente,
        };

        let orders_arc = Arc::clone(&self.orders);
        let riders_arc = Arc::clone(&self.riders);
        let conexiones_riders_cloned = self.conexiones_riders.clone();
        let order_id = order.id_pedido.clone();
        let x_pedido = msg.x_pedido;
        let y_pedido = msg.y_pedido;
        let id_pedido_str = msg.id_pedido.to_string();

        let bully_addr = self.bully_coordinator.clone();
        let soy_lider = self.lider;
        let order_for_backup = order.clone();

        tokio::spawn(async move {
            {
                let mut orders_guard = orders_arc.lock().await;
                orders_guard.insert(order_id.clone(), order);
            }

            if let Some(ref bully_coordinator) = bully_addr {
                if soy_lider {
                    let timestamp = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs();

                    let backup_data = BackupMessage::OrdenCompleta {
                        order_id: order_id.clone(),
                        ip_restaurante: order_for_backup.ip_restaurante.clone(),
                        restaurant_id: order_for_backup.restaurant_id.clone(),
                        position_dest: order_for_backup.position_dest,
                        position_resto: order_for_backup.position_resto,
                        estado: EstadoPedido::Pendiente,
                        rider_id: None,
                        id_cliente: order_for_backup.id_cliente.clone(),
                        timestamp,
                    };

                    bully_coordinator.do_send(EnviarBackupAPeers { backup_data });
                    // println!(
                    //     "[CoordinatorSender] Backup COMPLETO enviado para nueva orden (SOY LÍDER)"
                    // );
                } else {
                    // println!("[CoordinatorSender] No soy líder, no envío backup de nueva orden");
                }
            }

            let riders_data = {
                let riders_guard = riders_arc.lock().await;
                riders_guard.clone()
            };

            let riders_en_radio = CoordinatorSender::obtener_riders_en_radio(
                &riders_data,
                &conexiones_riders_cloned,
                x_pedido as i64,
                y_pedido as i64,
            )
            .await;

            for (rider_id, writer_arc) in riders_en_radio {
                let mensaje = NuevaOrdenMsg {
                    order_id: id_pedido_str.clone(),
                    x: x_pedido,
                    y: y_pedido,
                };

                tokio::spawn(async move {
                    let mut writer = writer_arc.lock().await;
                    if let Err(e) = enviar_mensaje(&mut *writer, NuevaOrden, &mensaje).await {
                        eprintln!("Error enviando mensaje a rider {}: {}", rider_id, e);
                    }
                });
            }
        });
    }
}

impl Handler<EnviarEstadoPedido> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: EnviarEstadoPedido, _ctx: &mut Self::Context) {
        // println!(
        //     "El Rider actualizo el estado del pedido {} al restaurante",
        //     msg.order_id
        // );

        let orders_arc = Arc::clone(&self.orders);
        let conexiones_restaurantes_cloned: Vec<(String, Arc<Mutex<WriteHalf<TcpStream>>>)> = self
            .conexiones_restaurantes
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();

        let conexiones_riders_cloned: Vec<(String, Arc<Mutex<WriteHalf<TcpStream>>>)> = self
            .conexiones_riders
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();

        let bully_addr = self.bully_coordinator.clone();
        let soy_lider = self.lider;

        tokio::spawn(async move {
            let mut resto_ip = "".to_string();
            let mut id_cliente = "".to_string();
            let mut rider_id = "".to_string();
            let mut orden_cancelada_por_cliente = false;

            {
                let mut orders_guard = orders_arc.lock().await;
                if let Some(order) = orders_guard.get_mut(&msg.order_id) {
                    resto_ip = order.ip_restaurante.clone();
                    id_cliente = order.id_cliente.clone();

                    match &order.status {
                        OrderStatus::Accepted { rider_id: r_id } => {
                            rider_id = r_id.clone();
                        }
                        OrderStatus::EnRouteToRestaurant { rider_id: r_id } => {
                            rider_id = r_id.clone();
                        }
                        _ => {}
                    }

                    match msg.estado {
                        EstadoPedido::Retirado => {
                            order.status = OrderStatus::EnRouteToRestaurant {
                                rider_id: rider_id.clone(),
                            };
                        }
                        EstadoPedido::Entregado => {
                            order.status = OrderStatus::Completed {
                                rider_id: rider_id.clone(),
                            };
                        }
                        EstadoPedido::Cancelado => {
                            orden_cancelada_por_cliente = true;
                            orders_guard.remove(&msg.order_id);
                            println!(
                                "Orden {} eliminada por cancelación del cliente",
                                msg.order_id
                            );
                        }
                        _ => {}
                    }
                }
            }

            if let Some(ref bully_coordinator) = bully_addr {
                if soy_lider {
                    let timestamp = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs();

                    let backup_data = BackupMessage::EstadoPedido {
                        order_id: msg.order_id.clone(),
                        rider_id: rider_id.clone(),
                        estado: msg.estado.clone(),
                        timestamp,
                    };

                    bully_coordinator.do_send(EnviarBackupAPeers { backup_data });
                }
            }

            if orden_cancelada_por_cliente && !rider_id.is_empty() {
                if let Some((_, rider_writer_arc)) = conexiones_riders_cloned
                    .iter()
                    .find(|(r_id, _)| r_id == &rider_id)
                {
                    let rider_writer_arc = Arc::clone(rider_writer_arc);
                    let order_id_clone = msg.order_id.clone();
                    let rider_id_clone = rider_id.clone();

                    tokio::spawn(async move {
                        if let Ok(mut rider_writer) = rider_writer_arc.try_lock() {
                            let cancelacion_msg = OrdenCanceladaMsg {
                                order_id: order_id_clone.clone(),
                            };

                            if let Err(e) = enviar_mensaje(
                                &mut *rider_writer,
                                TipoMensaje::OrdenCancelada,
                                &cancelacion_msg,
                            )
                            .await
                            {
                                eprintln!(
                                    "[CoordinatorSender] Error notificando cancelación a rider {}: {}",
                                    rider_id_clone, e
                                );
                            } else {
                                // println!(
                                //     "[CoordinatorSender] Rider {} notificado de cancelación por cliente",
                                //     rider_id_clone
                                // );
                            }
                        }
                    });
                }
            }

            println!(
                "Esta actualizando a el resto {}, order_id: {}",
                resto_ip, msg.order_id
            );

            if !orden_cancelada_por_cliente {
                if let Some((_, writer_arc)) = conexiones_restaurantes_cloned
                    .iter()
                    .find(|(ip, _)| ip == &resto_ip)
                {
                    let writer_arc = Arc::clone(writer_arc);
                    let estado_pedido = ActualizacionEstadoPedidoMsg {
                        id_pedido: msg.order_id.parse().unwrap(),
                        id_cliente,
                        estado: msg.estado.clone(),
                    };

                    tokio::spawn(async move {
                        let mut writer = writer_arc.lock().await;
                        if let Err(_e) = enviar_mensaje(
                            &mut *writer,
                            TipoMensaje::ActualizacionEstado,
                            &estado_pedido,
                        )
                        .await
                        {
                            // eprintln!("Error enviando mensaje: {}", e);
                        }
                    });
                }
            }
        });
    }
}

impl Handler<ActualizarPosicionRider> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: ActualizarPosicionRider, _ctx: &mut Self::Context) {
        println!(
            "Actualizar posicion de Rider {} a X:{} e Y:{}",
            msg.rider_id, msg.x, msg.y
        );

        let riders_arc = Arc::clone(&self.riders);
        let rider_id = msg.rider_id.clone();
        let new_x = msg.x;
        let new_y = msg.y;

        tokio::spawn(async move {
            let mut riders_guard = riders_arc.lock().await;

            if let Some(rider_info) = riders_guard.get_mut(&rider_id) {
                rider_info.x = new_x;
                rider_info.y = new_y;
                // println!(
                //     "[CoordinatorSender] Posición del Rider {} actualizada exitosamente a ({}, {})",
                //     rider_id, new_x, new_y
                // );
            } else {
                let nuevo_rider = Riderinfo::new(rider_id.clone(), new_x, new_y);
                riders_guard.insert(rider_id.clone(), nuevo_rider);
                // println!(
                //     "[CoordinatorSender] Rider {} no encontrado, creado nuevo con posición ({}, {})",
                //     rider_id, new_x, new_y
                // );
            }
        });
    }
}

impl Handler<SetLeaderMode> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: SetLeaderMode, _ctx: &mut Self::Context) {
        self.set_leader_mode(msg.is_leader);
    }
}

impl Handler<SetBullyCoordinator> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: SetBullyCoordinator, _ctx: &mut Self::Context) {
        self.set_bully_coordinator(msg.bully_addr);
    }
}

impl Handler<ActivarBackupEstado> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: ActivarBackupEstado, _ctx: &mut Self::Context) {
        let self_clone = self.clone();
        let es_lider = self.lider;
        tokio::spawn(async move {
            self_clone
                .activar_backup(msg.order_id, msg.rider_id, msg.estado, es_lider)
                .await;
        });
    }
}

impl Handler<ActualizarEstadoPedidoBackup> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: ActualizarEstadoPedidoBackup, _ctx: &mut Self::Context) {
        // println!(
        //     "[CoordinatorSender] Aplicando backup: Pedido {} - Estado {:?}",
        //     msg.order_id, msg.estado
        // );

        let orders_arc = Arc::clone(&self.orders);

        tokio::spawn(async move {
            let mut orders_guard = orders_arc.lock().await;

            if let Some(order) = orders_guard.get_mut(&msg.order_id) {
                match msg.estado {
                    EstadoPedido::Pendiente => {
                        order.status = OrderStatus::PendingAcceptance;
                    }
                    EstadoPedido::Aceptado => {
                        order.status = OrderStatus::Accepted {
                            rider_id: msg.rider_id.clone(),
                        };
                    }
                    EstadoPedido::Retirado => {
                        order.status = OrderStatus::EnRouteToRestaurant {
                            rider_id: msg.rider_id.clone(),
                        };
                    }
                    EstadoPedido::Entregado => {
                        order.status = OrderStatus::Completed {
                            rider_id: msg.rider_id.clone(),
                        };
                    }
                    _ => {}
                }

                // println!(
                //     "[CoordinatorSender] Estado de orden {} actualizado desde backup",
                //     msg.order_id
                // );
            } else {
                // println!(
                //     "[CoordinatorSender] Orden {} no existe localmente.",
                //     msg.order_id
                // );
                // println!(
                //     "[CoordinatorSender] PROBLEMA: No tengo información del restaurante para recrear la orden."
                // );
                // println!(
                //     "[CoordinatorSender] Necesito backup completo con información del restaurante."
                // );
            }
        });
    }
}

impl Handler<RecibirOrdenCompleta> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: RecibirOrdenCompleta, _ctx: &mut Self::Context) {
        // println!(
        //     "[CoordinatorSender] Recibiendo orden completa desde backup: {}",
        //     msg.order_id
        // );

        let orders_arc = Arc::clone(&self.orders);

        tokio::spawn(async move {
            let mut orders_guard = orders_arc.lock().await;

            let status = match (&msg.estado, &msg.rider_id) {
                (EstadoPedido::Pendiente, _) => OrderStatus::PendingAcceptance,
                (EstadoPedido::Aceptado, Some(rider_id)) => OrderStatus::Accepted {
                    rider_id: rider_id.clone(),
                },
                (EstadoPedido::Retirado, Some(rider_id)) => OrderStatus::EnRouteToRestaurant {
                    rider_id: rider_id.clone(),
                },
                (EstadoPedido::Entregado, Some(rider_id)) => OrderStatus::Completed {
                    rider_id: rider_id.clone(),
                },
                _ => OrderStatus::PendingAcceptance,
            };

            let order = Order {
                ip_restaurante: msg.ip_restaurante,
                id_pedido: msg.order_id.clone(),
                restaurant_id: msg.restaurant_id,
                position_dest: msg.position_dest,
                position_resto: msg.position_resto,
                status,
                id_cliente: msg.id_cliente,
            };

            orders_guard.insert(msg.order_id.clone(), order);
            // println!(
            //     "[CoordinatorSender] Orden completa {} creada desde backup",
            //     msg.order_id
            // );
        });
    }
}

impl Handler<EnviarDatosSincronizacion> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, _msg: EnviarDatosSincronizacion, _ctx: &mut Self::Context) {
        // println!(
        //     "[CoordinatorSender] Preparando datos de sincronización COMPLETA para coordinador {}",
        //     msg.target_coordinator
        // );

        let orders_arc = Arc::clone(&self.orders);
        let bully_addr = self.bully_coordinator.clone();

        tokio::spawn(async move {
            let orders_guard = orders_arc.lock().await;

            let mut ordenes_completas = Vec::new();

            for (_, order) in orders_guard.iter() {
                let (estado, rider_id) = match &order.status {
                    OrderStatus::PendingAcceptance => (EstadoPedido::Pendiente, None),
                    OrderStatus::Accepted { rider_id } => {
                        (EstadoPedido::Aceptado, Some(rider_id.clone()))
                    }
                    OrderStatus::EnRouteToRestaurant { rider_id } => {
                        (EstadoPedido::Retirado, Some(rider_id.clone()))
                    }
                    OrderStatus::Completed { rider_id } => {
                        (EstadoPedido::Entregado, Some(rider_id.clone()))
                    }
                    OrderStatus::Expired => (EstadoPedido::Cancelado, None),
                    OrderStatus::Rejected { rider_id } => {
                        (EstadoPedido::Cancelado, Some(rider_id.clone()))
                    }
                };

                let backup_orden_completa = BackupOrdenCompleta {
                    order_id: order.id_pedido.clone(),
                    ip_restaurante: order.ip_restaurante.clone(),
                    restaurant_id: order.restaurant_id.clone(),
                    position_dest: order.position_dest,
                    position_resto: order.position_resto,
                    estado,
                    rider_id,
                    id_cliente: order.id_cliente.clone(),
                    timestamp: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                };

                ordenes_completas.push(backup_orden_completa);
            }

            drop(orders_guard);

            // println!(
            //     "[CoordinatorSender] Enviando {} órdenes COMPLETAS de sincronización",
            //     ordenes_completas.len()
            // );

            if let Some(ref bully_coordinator) = bully_addr {
                let sync_data = BackupMessage::DatosSincronizacion {
                    pedidos: Vec::new(),
                    ordenes_completas,
                    from_id: 0,
                };

                bully_coordinator.do_send(EnviarBackupAPeers {
                    backup_data: sync_data,
                });
            }
        });
    }
}

impl Handler<AplicarSincronizacionCompleta> for CoordinatorSender {
    type Result = ();

    fn handle(&mut self, msg: AplicarSincronizacionCompleta, _ctx: &mut Self::Context) {
        // println!(
        //     "[CoordinatorSender] Aplicando sincronización completa de {} pedidos y {} órdenes completas",
        //     msg.pedidos.len(),
        //     msg.ordenes_completas.len()
        // );

        let orders_arc = Arc::clone(&self.orders);

        tokio::spawn(async move {
            let mut orders_guard = orders_arc.lock().await;

            for orden_completa in msg.ordenes_completas {
                let status = match (&orden_completa.estado, &orden_completa.rider_id) {
                    (EstadoPedido::Pendiente, _) => OrderStatus::PendingAcceptance,
                    (EstadoPedido::Aceptado, Some(rider_id)) => OrderStatus::Accepted {
                        rider_id: rider_id.clone(),
                    },
                    (EstadoPedido::Retirado, Some(rider_id)) => OrderStatus::EnRouteToRestaurant {
                        rider_id: rider_id.clone(),
                    },
                    (EstadoPedido::Entregado, Some(rider_id)) => OrderStatus::Completed {
                        rider_id: rider_id.clone(),
                    },
                    _ => OrderStatus::PendingAcceptance,
                };

                let order = Order {
                    ip_restaurante: orden_completa.ip_restaurante.clone(),
                    id_pedido: orden_completa.order_id.clone(),
                    restaurant_id: orden_completa.restaurant_id.clone(),
                    position_dest: orden_completa.position_dest,
                    position_resto: orden_completa.position_resto,
                    status,
                    id_cliente: orden_completa.id_cliente.clone(),
                };

                orders_guard.insert(orden_completa.order_id.clone(), order);
                // println!(
                //     "[CoordinatorSender] Orden COMPLETA {} sincronizada - Restaurante: {} - Estado: {:?}",
                //     orden_completa.order_id, orden_completa.ip_restaurante, orden_completa.estado
                // );
            }

            for backup_pedido in msg.pedidos {
                if let Some(existing_order) = orders_guard.get_mut(&backup_pedido.order_id) {
                    let new_status = match backup_pedido.estado {
                        EstadoPedido::Pendiente => OrderStatus::PendingAcceptance,
                        EstadoPedido::Aceptado => OrderStatus::Accepted {
                            rider_id: backup_pedido.rider_id.clone(),
                        },
                        EstadoPedido::Retirado => OrderStatus::EnRouteToRestaurant {
                            rider_id: backup_pedido.rider_id.clone(),
                        },
                        EstadoPedido::Entregado => OrderStatus::Completed {
                            rider_id: backup_pedido.rider_id.clone(),
                        },
                        EstadoPedido::Cancelado => OrderStatus::Expired,
                        _ => continue,
                    };

                    existing_order.status = new_status;
                    println!(
                        "Estado de orden {} actualizado - Estado: {:?}",
                        backup_pedido.order_id, backup_pedido.estado
                    );
                } else {
                    // println!(
                    //     "[CoordinatorSender] Backup simple para orden {} ignorado (no existe localmente)",
                    //     backup_pedido.order_id
                    // );
                }
            }

            // println!(
            //     "[CoordinatorSender] Sincronización completa aplicada - TODAS las órdenes tienen información completa del restaurante"
            // );
        });
    }
}
