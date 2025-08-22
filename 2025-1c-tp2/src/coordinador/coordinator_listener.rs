use super::mensajes::*;
use crate::common::protocolo::{EstadoPedido, MensajeRecibido, recibir_mensaje};
use crate::coordinador::coordinator_sender::CoordinatorSender;
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, split};
use tokio::net::{TcpListener, TcpStream};

const TEAM_SIZE: u16 = 3;
const TIMEOUT: Duration = Duration::from_secs(2);
const PORT_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// mensajes utilizados para sincronizacion y backup entre coordinadores
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum BackupMessage {
    EstadoPedido {
        order_id: String,
        rider_id: String,
        estado: EstadoPedido,
        timestamp: u64,
    },
    SolicitudSincronizacion {
        from_id: u16,
    },
    DatosSincronizacion {
        pedidos: Vec<BackupPedido>,
        ordenes_completas: Vec<BackupOrdenCompleta>,
        from_id: u16,
    },
    OrdenCompleta {
        order_id: String,
        ip_restaurante: String,
        restaurant_id: String,
        position_dest: (i32, i32),
        position_resto: (i32, i32),
        estado: EstadoPedido,
        rider_id: Option<String>,
        id_cliente: String,
        timestamp: u64,
    },
}

/// representa una orden completa para sincronizacion de backup
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct BackupOrdenCompleta {
    pub order_id: String,
    pub ip_restaurante: String,
    pub restaurant_id: String,
    pub position_dest: (i32, i32),
    pub position_resto: (i32, i32),
    pub estado: EstadoPedido,
    pub rider_id: Option<String>,
    pub id_cliente: String,
    pub timestamp: u64,
}

/// representa el estado de un pedido para backup
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct BackupPedido {
    pub order_id: String,
    pub rider_id: String,
    pub estado: EstadoPedido,
    pub timestamp: u64,
}

/// mensajes del algoritmo bully para eleccion de lider y backup
#[derive(Serialize, Deserialize, Debug)]
pub enum BullyMessage {
    Election { from_id: u16 },
    Ok { from_id: u16 },
    Coordinator { leader_id: u16 },
    BackupData { data: BackupMessage },
}

/// coordinador que implementa el algoritmo bully y maneja sincronizacion y backup
pub struct BullyCoordinator {
    pub id: u16,
    pub leader_id: Arc<Mutex<Option<u16>>>,
    pub coordinator_sender: Addr<CoordinatorSender>,
    pub got_ok: Arc<Mutex<bool>>,
    pub client_listener: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    pub backup_listener: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl BullyCoordinator {
    pub fn new(id: u16, coordinator_sender: Addr<CoordinatorSender>) -> Self {
        Self {
            id,
            leader_id: Arc::new(Mutex::new(None)),
            coordinator_sender,
            got_ok: Arc::new(Mutex::new(false)),
            client_listener: Arc::new(Mutex::new(None)),
            backup_listener: Arc::new(Mutex::new(None)),
        }
    }

    /// indica si el coordinador actual es el lider
    pub fn is_leader(&self) -> bool {
        if let Ok(leader) = self.leader_id.lock() {
            *leader == Some(self.id)
        } else {
            false
        }
    }

    /// obtiene la direccion de control para un id
    fn id_to_control_addr(id: u16) -> String {
        format!("127.0.0.1:{}", 10000 + id)
    }

    /// obtiene la direccion de backup para un id
    fn id_to_backup_addr(id: u16) -> String {
        format!("127.0.0.1:{}", 11000 + id)
    }

    /// envia un mensaje de backup a todos los peers
    pub async fn send_backup_to_peers(&self, backup_data: BackupMessage) {
        for peer_id in 0..TEAM_SIZE {
            if peer_id != self.id {
                self.send_backup_to_peer(peer_id, backup_data.clone()).await;
            }
        }
    }

    /// envia un mensaje de backup a un peer especifico
    async fn send_backup_to_peer(&self, peer_id: u16, backup_data: BackupMessage) {
        let addr = Self::id_to_backup_addr(peer_id);
        let message = BullyMessage::BackupData { data: backup_data };

        if let Ok(message_json) = serde_json::to_string(&message) {
            if let Ok(mut stream) = TcpStream::connect(&addr).await {
                if let Err(_e) = stream.write_all(message_json.as_bytes()).await {
                    return;
                }
                let _ = stream.write_all(b"\n").await;
            } //else {
            //     println!(
            //         "[Coordinator:{}] No pude conectar a coordinador {} para backup",
            //         self.id, peer_id
            //     );
            // }
        }
    }

    /// solicita sincronizacion completa a los peers
    pub async fn request_full_sync(&self) {
        let sync_request = BackupMessage::SolicitudSincronizacion { from_id: self.id };

        for peer_id in 0..TEAM_SIZE {
            if peer_id != self.id {
                self.send_backup_to_peer(peer_id, sync_request.clone())
                    .await;
            }
        }
    }

    /// inicia el listener de backup para recibir mensajes de otros coordinadores
    async fn start_backup_listener(&self) {
        let _self_id = self.id;
        let self_addr = self.clone();
        let backup_port = 11000 + self.id;

        let handle = tokio::spawn(async move {
            if let Ok(listener) = TcpListener::bind(format!("127.0.0.1:{}", backup_port)).await {
                loop {
                    if let Ok((mut stream, _)) = listener.accept().await {
                        let mut buffer = [0; 4096];
                        if let Ok(n) = stream.read(&mut buffer).await {
                            let data = String::from_utf8_lossy(&buffer[..n]);
                            for line in data.lines() {
                                if let Ok(BullyMessage::BackupData { data }) =
                                    serde_json::from_str::<BullyMessage>(line)
                                {
                                    self_addr.handle_backup_message(data).await;
                                }
                            }
                        }
                    }
                }
            }
        });

        *self.backup_listener.lock().unwrap() = Some(handle);
    }

    /// maneja un mensaje de backup recibido
    async fn handle_backup_message(&self, backup_msg: BackupMessage) {
        match backup_msg {
            BackupMessage::EstadoPedido {
                order_id,
                rider_id,
                estado,
                timestamp,
            } => {
                self.coordinator_sender
                    .do_send(ActualizarEstadoPedidoBackup {
                        order_id,
                        rider_id,
                        estado,
                        timestamp,
                    });
            }

            BackupMessage::OrdenCompleta {
                order_id,
                ip_restaurante,
                restaurant_id,
                position_dest,
                position_resto,
                estado,
                rider_id,
                id_cliente,
                timestamp,
            } => {
                self.coordinator_sender.do_send(RecibirOrdenCompleta {
                    order_id,
                    ip_restaurante,
                    restaurant_id,
                    position_dest,
                    position_resto,
                    estado,
                    rider_id,
                    id_cliente,
                    timestamp,
                });
            }

            BackupMessage::SolicitudSincronizacion { from_id } => {
                // println!(
                //     "[Coordinator:{}] Solicitud de sincronización de coordinador {}",
                //     self.id, from_id
                // );

                self.coordinator_sender.do_send(EnviarDatosSincronizacion {
                    target_coordinator: from_id,
                });
            }

            BackupMessage::DatosSincronizacion {
                pedidos,
                ordenes_completas,
                from_id: _,
            } => {
                self.coordinator_sender
                    .do_send(AplicarSincronizacionCompleta {
                        pedidos,
                        ordenes_completas,
                    });
            }
        }
    }

    /// verifica si el puerto 9000 esta disponible
    async fn is_port_9000_available(&self) -> bool {
        TcpStream::connect("127.0.0.1:9000").await.is_err()
    }

    /// verifica el estado del lider y lanza eleccion si es necesario
    async fn check_leader_status(&self) {
        if self.is_leader() {
            return;
        }

        let port_available = self.is_port_9000_available().await;

        if port_available {
            // println!(
            //     "[Coordinator:{}] Puerto 9000 libre - No hay líder activo",
            //     self.id
            // );
            // println!("[Coordinator:{}] INICIANDO NUEVA ELECCIÓN", self.id);
            self.start_election().await;
        } //else {
        //     println!(
        //         "[Coordinator:{}] Puerto 9000 ocupado - Líder activo",
        //         self.id
        //     );
        // }
    }

    /// envia mensajes de eleccion a los peers con id mayor
    async fn send_election(&self) -> bool {
        *self.got_ok.lock().unwrap() = false;

        let mut sent_any = false;
        for peer_id in (self.id + 1)..TEAM_SIZE {
            let addr = Self::id_to_control_addr(peer_id);
            let message = BullyMessage::Election { from_id: self.id };

            if let Ok(message_json) = serde_json::to_string(&message) {
                if let Ok(mut stream) = TcpStream::connect(&addr).await {
                    if stream.write_all(message_json.as_bytes()).await.is_ok() {
                        let _ = stream.write_all(b"\n").await;
                        sent_any = true;
                    }
                }
            }
        }
        sent_any
    }

    /// envia un mensaje OK a un peer
    async fn send_ok(&self, to_id: u16) {
        let addr = Self::id_to_control_addr(to_id);
        let message = BullyMessage::Ok { from_id: self.id };

        if let Ok(message_json) = serde_json::to_string(&message) {
            if let Ok(mut stream) = TcpStream::connect(&addr).await {
                let _ = stream.write_all(message_json.as_bytes()).await;
                let _ = stream.write_all(b"\n").await;
            }
        }
    }

    /// envia un mensaje de coordinador a un peer
    async fn send_coordinator_message(&self, to_id: u16) {
        let addr = Self::id_to_control_addr(to_id);
        let message = BullyMessage::Coordinator { leader_id: self.id };

        if let Ok(message_json) = serde_json::to_string(&message) {
            if let Ok(mut stream) = TcpStream::connect(&addr).await {
                let _ = stream.write_all(message_json.as_bytes()).await;
                let _ = stream.write_all(b"\n").await;
            }
        }
    }

    /// anuncia que este coordinador es el nuevo lider
    async fn announce_coordinator(&self) {
        println!("[Coordinator:{}] ME ANUNCIO COMO LÍDER", self.id);

        *self.leader_id.lock().unwrap() = Some(self.id);

        self.start_client_listener().await;

        self.request_full_sync().await;

        for peer_id in 0..TEAM_SIZE {
            if peer_id != self.id {
                let addr = Self::id_to_control_addr(peer_id);
                let message = BullyMessage::Coordinator { leader_id: self.id };

                if let Ok(message_json) = serde_json::to_string(&message) {
                    if let Ok(mut stream) = TcpStream::connect(&addr).await {
                        let _ = stream.write_all(message_json.as_bytes()).await;
                        let _ = stream.write_all(b"\n").await;
                    }
                }
            }
        }
    }

    /// inicia el listener de clientes en el puerto 9000
    async fn start_client_listener(&self) {
        let coordinator_sender = self.coordinator_sender.clone();
        let self_id = self.id;

        self.coordinator_sender
            .do_send(SetLeaderMode { is_leader: true });

        let handle = tokio::spawn(async move {
            for _attempt in 1..=10 {
                match TcpListener::bind("127.0.0.1:9000").await {
                    Ok(listener) => {
                        while let Ok((socket, addr)) = listener.accept().await {
                            let id_cliente = addr.to_string();
                            let (read_half, write_half) = split(socket);

                            coordinator_sender.do_send(RegistrarConexion {
                                id: id_cliente.clone(),
                                writer: write_half,
                            });

                            tokio::spawn(client_handler(
                                read_half,
                                id_cliente,
                                coordinator_sender.clone(),
                                self_id,
                            ));
                        }
                        break;
                    }

                    Err(_) => {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });

        *self.client_listener.lock().unwrap() = Some(handle);
    }

    /// deja de ser lider y libera recursos
    fn stop_being_leader(&self) {
        self.coordinator_sender
            .do_send(SetLeaderMode { is_leader: false });

        if let Some(handle) = self.client_listener.lock().unwrap().take() {
            handle.abort();
        }
    }

    /// inicia el proceso de eleccion de lider
    pub async fn start_election(&self) {
        println!("[Coordinator:{}] Iniciando proceso de elección", self.id);

        if self.is_leader() {
            self.stop_being_leader();
        }

        *self.leader_id.lock().unwrap() = None;

        let sent_messages = self.send_election().await;

        if !sent_messages {
            self.announce_coordinator().await;
            return;
        }

        tokio::time::sleep(TIMEOUT).await;

        let received_ok = *self.got_ok.lock().unwrap();
        if !received_ok {
            self.announce_coordinator().await;
        }
    }

    pub async fn handle_bully_message(&self, message: BullyMessage) {
        match message {
            BullyMessage::Election { from_id } => {
                // println!("[Coordinator:{}] Election recibido de {}", self.id, from_id);

                if from_id < self.id {
                    self.send_ok(from_id).await;

                    if !self.is_leader() {
                        let self_clone = self.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            self_clone.start_election().await;
                        });
                    } else {
                        // println!(
                        //     "[Coordinator:{}] Ya soy líder, no inicio nueva elección",
                        //     self.id
                        // );
                        self.send_coordinator_message(from_id).await;
                    }
                }
            }

            BullyMessage::Ok { from_id: _ } => {
                // println!("[Coordinator:{}] OK recibido de {}", self.id, from_id);
                *self.got_ok.lock().unwrap() = true;
            }

            BullyMessage::Coordinator { leader_id } => {
                println!(
                    "[Coordinator:{}] Nuevo líder anunciado: {}",
                    self.id, leader_id
                );

                if self.is_leader() && leader_id != self.id {
                    self.stop_being_leader();
                }

                *self.leader_id.lock().unwrap() = Some(leader_id);
            }

            BullyMessage::BackupData { data: _ } => {
                // println!(
                //     "[Coordinator:{}] Mensaje de backup recibido via control",
                //     self.id
                // );
            }
        }
    }
}

impl Clone for BullyCoordinator {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            leader_id: self.leader_id.clone(),
            coordinator_sender: self.coordinator_sender.clone(),
            got_ok: self.got_ok.clone(),
            client_listener: self.client_listener.clone(),
            backup_listener: self.backup_listener.clone(),
        }
    }
}

impl Actor for BullyCoordinator {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        // println!("[Coordinator:{}] Iniciando coordinador Bully", self.id);

        let self_clone = self.clone();
        tokio::spawn(async move {
            self_clone.start_backup_listener().await;
        });

        let self_addr = ctx.address();
        let control_port = 10000 + self.id;

        tokio::spawn(async move {
            if let Ok(listener) = TcpListener::bind(format!("127.0.0.1:{}", control_port)).await {
                // println!(
                //     "[Coordinator:{}] Control en puerto {}",
                //     control_port, control_port
                // );

                loop {
                    if let Ok((mut stream, _)) = listener.accept().await {
                        let mut buffer = [0; 1024];
                        if let Ok(n) = stream.read(&mut buffer).await {
                            let data = String::from_utf8_lossy(&buffer[..n]);
                            for line in data.lines() {
                                if let Ok(message) = serde_json::from_str::<BullyMessage>(line) {
                                    self_addr.do_send(HandleBullyMessage { message });
                                }
                            }
                        }
                    }
                }
            }
        });

        let delay_ms = 1000 + (self.id as u64 * 300);
        ctx.run_later(Duration::from_millis(delay_ms), |act, _ctx| {
            let act_clone = act.clone();
            tokio::spawn(async move {
                act_clone.start_election().await;
            });
        });

        ctx.run_interval(PORT_CHECK_INTERVAL, |act, _ctx| {
            let act_clone = act.clone();
            tokio::spawn(async move {
                act_clone.check_leader_status().await;
            });
        });
    }
}

/// handler para enviar backup a los peers
impl Handler<EnviarBackupAPeers> for BullyCoordinator {
    type Result = ();

    fn handle(&mut self, msg: EnviarBackupAPeers, _ctx: &mut Self::Context) {
        let self_clone = self.clone();
        tokio::spawn(async move {
            self_clone.send_backup_to_peers(msg.backup_data).await;
        });
    }
}

/// handler para mensajes bully recibidos
impl Handler<HandleBullyMessage> for BullyCoordinator {
    type Result = ();

    fn handle(&mut self, msg: HandleBullyMessage, _ctx: &mut Self::Context) {
        let self_clone = self.clone();
        tokio::spawn(async move {
            self_clone.handle_bully_message(msg.message).await;
        });
    }
}

/// handler para consultar si es lider
impl Handler<IsLeader> for BullyCoordinator {
    type Result = bool;

    fn handle(&mut self, _msg: IsLeader, _ctx: &mut Self::Context) -> Self::Result {
        self.is_leader()
    }
}

/// maneja la comunicacion con el cliente conectado al coordinador lider
async fn client_handler(
    mut reader: ReadHalf<TcpStream>,
    _direccion: String,
    coordinator_sender: Addr<CoordinatorSender>,
    _my_id: u16,
) {
    loop {
        match recibir_mensaje(&mut reader).await {
            Ok(MensajeRecibido::Identificacion(msg)) => {
                coordinator_sender.do_send(RegistrarIdentificacion {
                    tipo: msg.tipo,
                    ip: msg.ip,
                    user_id: msg.user_id,
                    x: msg.x,
                    y: msg.y,
                });
            }

            Ok(MensajeRecibido::SolicitarRepartidorPedido(msg)) => {
                coordinator_sender.do_send(EnviarOrden {
                    ip_user: msg.ip_user,
                    id_pedido: msg.id_pedido,
                    x_pedido: msg.x_pedido,
                    y_pedido: msg.y_pedido,
                    x_restaurante: msg.x_restaurante,
                    y_restaurante: msg.y_restaurante,
                    id_cliente: msg.id_cliente,
                });
            }

            Ok(MensajeRecibido::AceptarOrden(msg)) => {
                coordinator_sender.do_send(AceptarOrdenRider {
                    order_id: msg.order_id,
                    rider_id: msg.rider_id,
                });
            }

            Ok(MensajeRecibido::ActualizarPosicionRider(msg)) => {
                coordinator_sender.do_send(ActualizarPosicionRider {
                    rider_id: msg.rider_id,
                    x: msg.x as i64,
                    y: msg.y as i64,
                });
            }

            Ok(MensajeRecibido::PedidoRetirado(msg)) => {
                coordinator_sender.do_send(EnviarEstadoPedido {
                    order_id: msg.order_id.clone(),
                    rider_id: msg.rider_id.clone(),
                    estado: EstadoPedido::Retirado,
                });

                coordinator_sender.do_send(ActivarBackupEstado {
                    order_id: msg.order_id,
                    rider_id: msg.rider_id,
                    estado: EstadoPedido::Retirado,
                });
            }

            Ok(MensajeRecibido::PedidoEntregado(msg)) => {
                coordinator_sender.do_send(EnviarEstadoPedido {
                    order_id: msg.order_id.clone(),
                    rider_id: msg.rider_id.clone(),
                    estado: EstadoPedido::Entregado,
                });

                coordinator_sender.do_send(ActivarBackupEstado {
                    order_id: msg.order_id,
                    rider_id: msg.rider_id,
                    estado: EstadoPedido::Entregado,
                });
            }

            Ok(MensajeRecibido::OrdenCancelada(msg)) => {
                coordinator_sender.do_send(EnviarEstadoPedido {
                    order_id: msg.order_id.clone(),
                    rider_id: "".to_string(),
                    estado: EstadoPedido::Cancelado,
                });

                coordinator_sender.do_send(ActivarBackupEstado {
                    order_id: msg.order_id,
                    rider_id: "".to_string(),
                    estado: EstadoPedido::Cancelado,
                });
            }

            Err(_) => {
                break;
            }

            _ => {}
        }
    }
}
