use crate::common::protocolo::EstadoPedido;
use crate::coordinador::coordinator_listener::{
    BackupMessage, BackupOrdenCompleta, BackupPedido, BullyCoordinator, BullyMessage,
};
use actix::{Addr, Message};
use serde::{Deserialize, Serialize};
use tokio::io::WriteHalf;
use tokio::net::TcpStream;

/// Mensajes de consenso y latidos entre líderes y seguidores
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum LeaderMessage {
    /// Solicitud de voto para elección de líder
    RequestVote { candidate_id: String, term: u64 },
    /// Respuesta a solicitud de voto
    VoteResponse {
        voter_id: String,
        granted: bool,
        term: u64,
    },
    /// Latido enviado por el líder
    Heartbeat { leader_id: String, term: u64 },
    /// Respuesta al latido del líder
    HeartbeatResponse { follower_id: String, term: u64 },
}

/// Estado de una orden en el sistema
#[derive(Debug, Clone, PartialEq)]
pub enum OrderStatus {
    PendingAcceptance,
    Accepted { rider_id: String },
    EnRouteToRestaurant { rider_id: String },
    Completed { rider_id: String },
    Expired,
    Rejected { rider_id: String },
}

/// Mensaje para registrar una nueva conexión entrante
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarConexion {
    pub id: String,
    pub writer: WriteHalf<TcpStream>,
}

/// Mensaje para registrar la identificación de un cliente (rider o restaurante)
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarIdentificacion {
    pub tipo: usize,
    pub ip: String,
    pub user_id: String,
    pub x: i64,
    pub y: i64,
}

/// Mensaje para aceptar una orden por parte de un rider
#[derive(Message)]
#[rtype(result = "()")]
pub struct AceptarOrdenRider {
    pub order_id: String,
    pub rider_id: String,
}

/// Estructura que representa una orden en el sistema
#[derive(Debug, Clone)]
pub struct Order {
    pub ip_restaurante: String,
    pub id_pedido: String,
    pub restaurant_id: String,
    pub position_dest: (i32, i32),
    pub position_resto: (i32, i32),
    pub status: OrderStatus,
    pub id_cliente: String,
}

/// Mensaje para enviar una nueva orden al coordinador
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarOrden {
    pub ip_user: String,
    pub id_pedido: i32,
    pub x_pedido: i32,
    pub y_pedido: i32,
    pub x_restaurante: i32,
    pub y_restaurante: i32,
    pub id_cliente: String,
}

/// Mensaje para indicar que un rider retira un pedido
#[derive(Message)]
#[rtype(result = "()")]
pub struct RiderRetiroPedido {
    pub order_id: String,
    pub rider_id: String,
}

/// Mensaje para enviar el estado actualizado de un pedido
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarEstadoPedido {
    pub order_id: String,
    pub rider_id: String,
    pub estado: EstadoPedido,
}

/// Mensaje para indicar que un rider entregó un pedido
#[derive(Message)]
#[rtype(result = "()")]
pub struct RiderEntregoPedido {
    pub order_id: String,
    pub rider_id: String,
}

/// Mensaje para actualizar la posición de un rider
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarPosicionRider {
    pub rider_id: String,
    pub x: i64,
    pub y: i64,
}

/// Mensaje para indicar que el actor debe convertirse en líder (nombre alternativo)
#[derive(Message)]
#[rtype(result = "()")]
pub struct BecomeLiderMessage;

/// Mensaje para indicar que el actor debe convertirse en líder
#[derive(Message)]
#[rtype(result = "()")]
pub struct BecomeLeader;

/// Mensaje para indicar que el actor debe dejar de ser líder
#[derive(Message)]
#[rtype(result = "()")]
pub struct StepDown;

/// Mensaje para cambiar el modo líder/follower del coordinador
#[derive(actix::Message)]
#[rtype(result = "()")]
pub struct SetLeaderMode {
    pub is_leader: bool,
}

/// Mensaje para iniciar una elección de líder
#[derive(Message)]
#[rtype(result = "()")]
pub struct StartElection;

/// Mensaje para procesar un mensaje de líder recibido
#[derive(Message)]
#[rtype(result = "()")]
pub struct ProcessLeaderMessage {
    pub message: LeaderMessage,
    pub from_addr: String,
}

/// Mensaje para enviar latidos periódicos (heartbeat)
#[derive(Message)]
#[rtype(result = "()")]
pub struct SendHeartbeats;

/// Mensaje para consultar si el actor es líder
#[derive(Message)]
#[rtype(result = "bool")]
pub struct IsLeader;

/// Mensaje para obtener el líder actual
#[derive(Message)]
#[rtype(result = "Option<String>")]
pub struct GetCurrentLeader;

/// Mensaje para manejar un mensaje del algoritmo Bully
#[derive(actix::Message)]
#[rtype(result = "()")]
pub struct HandleBullyMessage {
    pub message: BullyMessage,
}

/// Mensaje para enviar backup a los peers
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarBackupAPeers {
    pub backup_data: BackupMessage,
}

/// Mensaje para activar backup de estado de pedido
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActivarBackupEstado {
    pub order_id: String,
    pub rider_id: String,
    pub estado: EstadoPedido,
}

/// Mensaje para actualizar el estado de un pedido desde backup
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarEstadoPedidoBackup {
    pub order_id: String,
    pub rider_id: String,
    pub estado: EstadoPedido,
    pub timestamp: u64,
}

/// Mensaje para enviar datos de sincronización completa a otro coordinador
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarDatosSincronizacion {
    pub target_coordinator: u16,
}

/// Mensaje para aplicar una sincronización completa recibida
#[derive(Message)]
#[rtype(result = "()")]
pub struct AplicarSincronizacionCompleta {
    pub pedidos: Vec<BackupPedido>,
    pub ordenes_completas: Vec<BackupOrdenCompleta>,
}

/// Mensaje para setear la referencia al BullyCoordinator
#[derive(actix::Message)]
#[rtype(result = "()")]
pub struct SetBullyCoordinator {
    pub bully_addr: Addr<BullyCoordinator>,
}

/// Mensaje para recibir una orden completa desde backup
#[derive(Message)]
#[rtype(result = "()")]
pub struct RecibirOrdenCompleta {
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
