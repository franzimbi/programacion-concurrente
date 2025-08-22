use actix::Message;
use tokio::io::WriteHalf;
use tokio::net::TcpStream;

/// Mensaje para registrar una nueva conexión entrante (solo la parte de escritura del stream)
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarConexion {
    pub id: String,
    pub writer: WriteHalf<TcpStream>, // solo la parte de escritura
}

/// Mensaje para enviar la identificación de un usuario al coordinador
#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarIdentificacion {
    pub user_ip: String,
    pub ip_coordinador: String,
    pub user_id: String,
    pub x: i64,
    pub y: i64,
}

/// Mensaje que indica que una orden fue recibida por el usuario
#[derive(Message)]
#[rtype(result = "()")]
pub struct OrdenRecibida {
    pub user_ip: String,
    pub ip_coordinador: String,
}

/// Mensaje para aceptar una orden por parte de un rider
#[derive(Message)]
#[rtype(result = "()")]
pub struct AceptarOrden {
    pub order_id: String,
    pub rider_id: String,
}

/// Mensaje para notificar la llegada de una nueva orden
#[derive(Message)]
#[rtype(result = "()")]
pub struct NuevaOrden {
    pub order_id: String,
}

/// Mensaje que contiene los datos de una orden a entregar
#[derive(Message)]
#[rtype(result = "()")]
pub struct OrdenAEntregar {
    pub order_id: String,
    pub x_resto: i32,
    pub y_resto: i32,
    pub x_dest: i32,
    pub y_dest: i32,
}

/// Mensaje para actualizar la posición de un rider
#[derive(Message)]
#[rtype(result = "()")]
pub struct PosicionActualizada {
    pub rider_id: String,
    pub x: i32,
    pub y: i32,
}

/// Mensaje para indicar que un pedido fue entregado
#[derive(Message)]
#[rtype(result = "()")]
pub struct PedidoEntregado {
    pub rider_id: String,
    pub order_id: String,
}

/// Mensaje para indicar que un pedido fue retirado
#[derive(Message)]
#[rtype(result = "()")]
pub struct PedidoRetirado {
    pub rider_id: String,
    pub order_id: String,
}

/// Mensaje para notificar un cambio de coordinador
#[derive(Message)]
#[rtype(result = "()")]
pub struct CambioCoordinador {
    pub coordinador_ip: String,
}

/// Mensaje para notificar un cambio de coordinador
#[derive(Message)]
#[rtype(result = "()")]
pub struct OrdenCancelada {}
