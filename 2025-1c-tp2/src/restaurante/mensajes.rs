use super::pedido::Pedido;
use crate::common::protocolo::{EstadoPedido, PedidoStruct, RestauranteStruct};
use crate::restaurante::distribuidor_pedidos::DistribuidorPedidos;
use crate::restaurante::pedidos_receiver::PedidosReceiver;
use crate::restaurante::restaurant_sender::RestauranteSender;
use actix::{Addr, Message};
use tokio::io::WriteHalf;
use tokio::net::TcpStream;
use uuid::Uuid;

// Mensajes
#[derive(Message)]
#[rtype(result = "()")]
pub struct CrearNuevoPedido {
    // pedido que previamente se acepto
    pub id_cliente: String,
    pub id_pedido: i32,
    //pub addr_communicator: Addr<RestauranteCommunicator>,
    pub communicator_addr: Addr<RestauranteSender>,
    pub x_pedido: i32,
    pub y_pedido: i32,
    pub monto: i32,
}

#[derive(Message)]
#[rtype(result = "bool")]
pub struct ValidarPedido {
    //del commit de dos fases del comensal
    pub id_pedido: i32,
    pub communicator_addr: Addr<RestauranteSender>,
    pub id_cliente: String,
    pub request_id: Uuid,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct DestruirPedido {
    pub id_cliente: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EntregarPedido {
    pub id_pedido: i32,
    pub pedido_dir: Addr<Pedido>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConfirmacionEntrega {
    pub id: u32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarEstadoPedido {
    pub id_pedido: i32,
    pub id_cliente: String,
    pub estado: EstadoPedido,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarConexion {
    pub id: String,
    pub writer: WriteHalf<TcpStream>, // solo la parte de escritura
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ResponderSolicitudPedir {
    pub respuesta: bool,
    pub id_pedido: i32,
    pub id_cliente: String,
    pub request_id: Uuid,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarEstadoPedido {
    pub estado: String,
    pub id_pedido: i32,
    pub id_cliente: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaDelRestaurante {
    pub resultado: bool,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct AbortarPedido {
    pub id_pedido: i32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConectarACoordinador {
    pub direccion: String,
    pub distribuidor_addr: Addr<DistribuidorPedidos>,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct SolicitarRepartidor {
    //pub id_pedido: i32,
    pub pedido_dir: Addr<Pedido>,
    //pub ip_coordinador: String,
    pub pedido: PedidoStruct,
    pub restaurante_info: RestauranteStruct,
    pub ip_coordinador: String,
    pub id_cliente: String,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct DesconectarCliente {
    pub id: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct FinalizarPedido;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConexionFallida;

#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarIdentificacion {
    pub ip_coordinador: String,
    pub ip_resto: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConfirmacionRepartidor {
    pub pedido_id: i32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ComunicarDireccionDistrbuidor {
    pub direccion: Addr<DistribuidorPedidos>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ComunicarDireccionPedidosReceiver {
    pub direccion: Addr<PedidosReceiver>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarEstado {
    pub estado: EstadoPedido,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ComunicarCancelacionPedido {
    pub estado: EstadoPedido,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ComunicarDesconexionCliente {
    pub id_cliente: String,
}

#[derive(Message)]
#[rtype(result = "Option<i32>")]
pub struct ObtenerIdPedidoDeCliente {
    pub id_cliente: String,
}

#[derive(Message)]
#[rtype(result = "i32")]
pub struct ObtenerIdPedido {}

#[derive(Message)]
#[rtype(result = "()")]
pub struct FinalizarDesconexionCliente {
    pub id_cliente: String,
    pub id_pedido: i32,
}
