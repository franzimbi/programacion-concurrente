use serde::{Deserialize, Serialize};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

/// representa los posibles estados de un pedido
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EstadoPedido {
    Inicializado,
    PreparandoPedidoEnRestaurante,
    PedidoListoParaSolicitarRepartidor,
    TomadoPorRepartidor,
    Retirado,
    Pendiente,
    Cancelado,
    Aceptado,
    Entregado,
    Fallido,
}

/// estructura con los datos de un pedido
#[derive(Clone)]
pub struct PedidoStruct {
    pub x: i32,
    pub y: i32,
    pub monto: i32,
    pub id: i32,
}

/// estructura con los datos de un restaurante
#[derive(Clone)]
pub struct RestauranteStruct {
    pub ubicacion: (i32, i32),
    pub ip_addr: String,
}

/// mensaje para consultar si el restaurante puede aceptar el pedido
#[derive(Serialize, Deserialize, Debug)]
pub struct SolicitudDisponibilidadPedirMsg {
    pub id_pedido: i32,
    pub nombre: String,
    pub request_id: Uuid,
}

/// mensaje de respuesta a la consulta de disponibilidad de pedido
#[derive(Serialize, Deserialize, Debug)]
pub struct RespuestaDisponibilidadPedirMsg {
    pub id_pedido: i32,
    pub respuesta: bool,
    pub request_id: Uuid,
}

/// mensaje para enviar el pedido confirmado al restaurante
#[derive(Serialize, Deserialize, Debug)]
pub struct ConfirmacionPedidoClienteMsg {
    pub nombre: String,
    pub id_pedido: i32,
    pub x_pedido: i32,
    pub y_pedido: i32,
    pub monto: i32,
}

/// mensaje para actualizar el estado de un pedido
#[derive(Serialize, Deserialize, Debug)]
pub struct ActualizacionEstadoPedidoMsg {
    pub id_pedido: i32,
    pub id_cliente: String,
    pub estado: EstadoPedido,
}

/// mensaje para indicar que se debe abortar el pedido
#[derive(Serialize, Deserialize, Debug)]
pub struct AbortarPedidoMsg {
    pub id_pedido: i32,
}

/// mensaje para solicitar un repartidor para un pedido
#[derive(Serialize, Deserialize, Debug)]
pub struct SolicitarRepartidorPedidoMsg {
    pub ip_user: String,
    pub id_pedido: i32,
    pub x_pedido: i32,
    pub y_pedido: i32,
    pub x_restaurante: i32,
    pub y_restaurante: i32,
    pub id_cliente: String,
}

/// mensaje de confirmacion de registro
#[derive(Serialize, Deserialize, Debug)]
pub struct RegistrationAckMsg {
    pub success: bool,
    pub message: String,
}

/// mensaje para solicitar un repartidor al coordinador de repartidores para un pedido
#[derive(Serialize, Deserialize, Debug)]
pub struct SolicitudDeIndentificacionMsg {
    pub ip_coordinador: String,
    pub ip_user: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct IdentificacionMsg {
    pub tipo: usize,
    pub ip: String,
    pub x: i64,
    pub y: i64,
    pub user_id: String,
}

/// mensaje para informar una nueva orden
#[derive(Serialize, Deserialize, Debug)]
pub struct NuevaOrdenMsg {
    pub order_id: String,
    pub x: i32,
    pub y: i32,
}

/// mensaje para informar que una orden fue tomada
#[derive(Serialize, Deserialize, Debug)]
pub struct OrdenTomadaMsg {
    pub order_id: String,
    pub x_resto: i32,
    pub y_resto: i32,
    pub x_dest: i32,
    pub y_dest: i32,
}

/// mensaje para informar quien tomo la orden
#[derive(Serialize, Deserialize, Debug)]
pub struct OrdenTomadaPorMsg {
    pub order_id: String,
    pub rider_id: String,
}

/// mensaje para confirmar que una orden fue tomada
#[derive(Serialize, Deserialize, Debug)]
pub struct OrdenConfirmadaMsg {
    pub order_id: String,
    pub rider_id: String,
}

/// mensaje para actualizar la posicion de un repartidor
#[derive(Serialize, Deserialize, Debug)]
pub struct ActualizarPosicionRiderMsg {
    pub rider_id: String,
    pub x: i32,
    pub y: i32,
}

/// mensaje para aceptar una orden
#[derive(Serialize, Deserialize, Debug)]
pub struct AceptarOrdenMsg {
    pub order_id: String,
    pub rider_id: String,
}

/// mensaje para informar el estado de una orden
#[derive(Serialize, Deserialize, Debug)]
pub struct EstadoOrdenMsg {
    pub order_id: String,
    pub status: String,
}

/// mensaje para informar que un pedido fue entregado
#[derive(Serialize, Deserialize, Debug)]
pub struct PedidoEntregadoMsg {
    pub order_id: String,
    pub rider_id: String,
}

/// mensaje para informar que un pedido fue retirado
#[derive(Serialize, Deserialize, Debug)]
pub struct PedidoRetiradoMsg {
    pub order_id: String,
    pub rider_id: String,
}

/// mensaje para informar el cambio de coordinador
#[derive(Serialize, Deserialize, Debug)]
pub struct CambioCoordinadorMsg {
    pub nueva_ip_coordinador: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteRequestMsg {
    pub term: u64,
    pub candidate_id: String,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteResponseMsg {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatMsg {
    pub term: u64,
    pub leader_id: String,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>, // Para replicación de logs
    pub leader_commit: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatResponseMsg {
    pub term: u64,
    pub success: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub command: String, // Comando a replicar
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct PingMsg {
    pub order_id: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct OrdenCanceladaMsg {
    pub order_id: String,
}

/// representa los distintos mensajes recibidos por el sistema
#[derive(Debug)]
pub enum MensajeRecibido {
    ConfirmacionPedido(ConfirmacionPedidoClienteMsg),
    ActualizacionEstado(ActualizacionEstadoPedidoMsg),
    SolicitudDisponibilidad(SolicitudDisponibilidadPedirMsg),
    RespuestaDisponibilidad(RespuestaDisponibilidadPedirMsg),
    AbortarPedido(AbortarPedidoMsg),
    SolicitarRepartidorPedido(SolicitarRepartidorPedidoMsg),
    RegistrationAck(RegistrationAckMsg),
    SolicitudDeIdentificacion(SolicitudDeIndentificacionMsg),
    Identificacion(IdentificacionMsg),
    NuevaOrden(NuevaOrdenMsg),
    OrdenTomada(OrdenTomadaMsg),
    OrdenTomadaPor(OrdenTomadaPorMsg),
    OrdenConfirmada(OrdenConfirmadaMsg),
    ActualizarPosicionRider(ActualizarPosicionRiderMsg),
    AceptarOrden(AceptarOrdenMsg),
    EstadoOrden(EstadoOrdenMsg),
    PedidoEntregado(PedidoEntregadoMsg),
    PedidoRetirado(PedidoRetiradoMsg),
    CambioCoordinador(CambioCoordinadorMsg),
    VoteRequest(VoteRequestMsg),
    VoteResponse(VoteResponseMsg),
    Heartbeat(HeartbeatMsg),
    Ping(PingMsg),
    OrdenCancelada(OrdenCanceladaMsg),
}

/// representa los distintos tipos de mensajes que se pueden enviar
pub enum TipoMensaje {
    ConfirmacionPedido = 1,
    ActualizacionEstado = 2,
    SolicitudDisponibilidad = 3,
    RespuestaDisponibilidad = 4,
    AbortarPedido = 5,
    SolicitarRepartidorPedido = 6,
    RegistrationAck = 7,
    SolicitudDeIndentificacion = 8,
    Identificacion = 9,
    NuevaOrden = 10,
    OrdenTomada = 11,
    OrdenTomadaPor = 12,
    OrdenConfirmada = 13,
    ActualizarPosicionRider = 14,
    AceptarOrden = 15,
    EstadoOrden = 16,
    PedidoEntregado = 17,
    PedidoRetirado = 18,
    CambioCoordinador = 19,
    VoteRequest = 20,
    VoteResponse = 21,
    Heartbeat = 22,
    Ping = 23,
    OrdenCancelada = 24,
}

impl TipoMensaje {
    /// convierte un byte en el tipo de mensaje correspondiente
    pub fn frombyte(b: u8) -> Option<TipoMensaje> {
        match b {
            1 => Some(TipoMensaje::ConfirmacionPedido),
            2 => Some(TipoMensaje::ActualizacionEstado),
            3 => Some(TipoMensaje::SolicitudDisponibilidad),
            4 => Some(TipoMensaje::RespuestaDisponibilidad),
            5 => Some(TipoMensaje::AbortarPedido),
            6 => Some(TipoMensaje::SolicitarRepartidorPedido),
            7 => Some(TipoMensaje::RegistrationAck),
            8 => Some(TipoMensaje::SolicitudDeIndentificacion),
            9 => Some(TipoMensaje::Identificacion),
            10 => Some(TipoMensaje::NuevaOrden),
            11 => Some(TipoMensaje::OrdenTomada),
            12 => Some(TipoMensaje::OrdenTomadaPor),
            13 => Some(TipoMensaje::OrdenConfirmada),
            14 => Some(TipoMensaje::ActualizarPosicionRider),
            15 => Some(TipoMensaje::AceptarOrden),
            16 => Some(TipoMensaje::EstadoOrden),
            17 => Some(TipoMensaje::PedidoEntregado),
            18 => Some(TipoMensaje::PedidoRetirado),
            19 => Some(TipoMensaje::CambioCoordinador),
            23 => Some(TipoMensaje::Ping),
            24 => Some(TipoMensaje::OrdenCancelada),
            _ => None,
        }
    }
}

/// envia un mensaje serializado por el stream
pub async fn enviar_mensaje<T: Serialize>(
    stream: &mut (impl AsyncWrite + Unpin),
    tipo: TipoMensaje,
    msg: &T,
) -> std::io::Result<()> {
    let payload = serde_json::to_vec(msg).expect("Falló serialización JSON");

    let tipo_byte = tipo as u8;
    let len_bytes = (payload.len() as u32).to_be_bytes();

    stream.write_all(&[tipo_byte]).await?;
    stream.write_all(&len_bytes).await?;
    stream.write_all(&payload).await?;
    stream.flush().await?;
    Ok(())
}

/// recibe y deserializa un mensaje del stream
pub async fn recibir_mensaje(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<MensajeRecibido> {
    // Leer el tipo de mensaje (1 byte)
    let mut tipo_buf = [0u8; 1];
    stream.read_exact(&mut tipo_buf).await?;

    let tipo = TipoMensaje::frombyte(tipo_buf[0])
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Tipo de mensaje desconocido"))?;

    // Leer longitud (4 bytes)
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;

    // Leer el payload
    let mut payload_buf = vec![0u8; len];
    stream.read_exact(&mut payload_buf).await?;

    // Deserializar según el tipo
    let msg = match tipo {
        TipoMensaje::ConfirmacionPedido => {
            let data: ConfirmacionPedidoClienteMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::ConfirmacionPedido(data)
        }
        TipoMensaje::ActualizacionEstado => {
            let data: ActualizacionEstadoPedidoMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::ActualizacionEstado(data)
        }
        TipoMensaje::SolicitudDisponibilidad => {
            let data: SolicitudDisponibilidadPedirMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::SolicitudDisponibilidad(data)
        }
        TipoMensaje::RespuestaDisponibilidad => {
            let data: RespuestaDisponibilidadPedirMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::RespuestaDisponibilidad(data)
        }
        TipoMensaje::AbortarPedido => {
            let data: AbortarPedidoMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::AbortarPedido(data)
        }
        TipoMensaje::SolicitarRepartidorPedido => {
            let data: SolicitarRepartidorPedidoMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::SolicitarRepartidorPedido(data)
        }
        TipoMensaje::RegistrationAck => {
            let data: RegistrationAckMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::RegistrationAck(data)
        }
        TipoMensaje::SolicitudDeIndentificacion => {
            let data: SolicitudDeIndentificacionMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::SolicitudDeIdentificacion(data)
        }
        TipoMensaje::Identificacion => {
            let data: IdentificacionMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::Identificacion(data)
        }
        TipoMensaje::NuevaOrden => {
            let data: NuevaOrdenMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::NuevaOrden(data)
        }
        TipoMensaje::OrdenTomada => {
            let data: OrdenTomadaMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::OrdenTomada(data)
        }
        TipoMensaje::OrdenTomadaPor => {
            let data: OrdenTomadaPorMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::OrdenTomadaPor(data)
        }
        TipoMensaje::OrdenConfirmada => {
            let data: OrdenConfirmadaMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::OrdenConfirmada(data)
        }
        TipoMensaje::ActualizarPosicionRider => {
            let data: ActualizarPosicionRiderMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::ActualizarPosicionRider(data)
        }
        TipoMensaje::AceptarOrden => {
            let data: AceptarOrdenMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::AceptarOrden(data)
        }
        TipoMensaje::EstadoOrden => {
            let data: EstadoOrdenMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::EstadoOrden(data)
        }
        TipoMensaje::PedidoEntregado => {
            let data: PedidoEntregadoMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::PedidoEntregado(data)
        }
        TipoMensaje::PedidoRetirado => {
            let data: PedidoRetiradoMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::PedidoRetirado(data)
        }
        TipoMensaje::CambioCoordinador => {
            let data: CambioCoordinadorMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::CambioCoordinador(data)
        }
        TipoMensaje::VoteRequest => {
            let data: VoteRequestMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::VoteRequest(data)
        }
        TipoMensaje::VoteResponse => {
            let data: VoteResponseMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::VoteResponse(data)
        }
        TipoMensaje::Heartbeat => {
            let data: HeartbeatMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::Heartbeat(data)
        }
        TipoMensaje::Ping => {
            let data: PingMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::Ping(data)
        }
        TipoMensaje::OrdenCancelada => {
            let data: OrdenCanceladaMsg = serde_json::from_slice(&payload_buf)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            MensajeRecibido::OrdenCancelada(data)
        }
    };

    Ok(msg)
}

/// mensaje de registro para riders y restaurantes
#[derive(Debug, Serialize, Deserialize)]
pub enum RegistrationMessage {
    RegisterRider {
        id: String,
        x: i32,
        y: i32,
    },
    RegisterRestaurant {
        id: String,
        name: String,
        x: i32,
        y: i32,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum IncomingMessage {
    Registration(RegistrationMessage),
    RiderAction(ClientMessage),
    RestaurantAction(RestaurantMessage),
}

/// representa las acciones posibles de un repartidor
#[derive(Debug, Serialize, Deserialize)]
pub enum ClientMessage {
    UpdatePosition { x: i32, y: i32 },
    AcceptOrder { order_id: String, x: i32, y: i32 },
}

/// representa las acciones posibles de un restaurante
#[derive(Debug, Serialize, Deserialize)]
pub enum RestaurantMessage {
    RequestNewOrder {
        order_id: String,
        x: i32,
        y: i32,
        description: String,
    },
    OrderReady {
        order_id: String,
        restaurant_id: String,
    },
}

/// representa los mensajes que puede enviar el servidor
#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum ServerMessage {
    RegistrationAck { success: bool, message: String },
    NewOrder { order_id: String, x: i32, y: i32 },
    OrderTaken { order_id: String, x: i32, y: i32 },
    OrderTakenBy { order_id: String, rider_id: String },
    OrderConfirmed { order_id: String, rider_id: String },
}

/// mensaje de coordinacion para el consenso
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type")]
pub enum CoordinatorMessage {
    Token,
}
