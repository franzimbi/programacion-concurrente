use crate::comensal::cliente::Comensal;
use crate::common::protocolo::{EstadoPedido, PedidoStruct};
use actix::prelude::*;

#[derive(Message)]
#[rtype(result = "Vec<RestauranteCercano>")]
pub struct GetRestaurantes {
    pub x: i32,
    pub y: i32,
}

#[derive(Clone)]
pub struct RestauranteCercano {
    pub nombre: String,
    pub direccion: String,
}

#[derive(Message)]
#[rtype(result = "bool")]
pub struct ValidarTarjeta {
    pub id_pedido: i32,
    pub monto: i32,
}

#[derive(Message)]
#[rtype(result = "bool")]
pub struct ValidarPedidoYTarjeta {
    pub id_pedido: i32,
    pub id_restaurante: String,
    pub costo: i32,
    pub pedido: PedidoStruct,
    pub addr_comensal: Addr<Comensal>,
}

#[derive(Message)]
#[rtype(result = "bool")]
pub struct ValidarConRestaurantePedido {
    pub nombre: String,
    pub id_pedido: i32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConfirmarConRestaurantePedido {
    pub id_pedido: i32,
    pub restaurante: String,
    pub pedido: PedidoStruct,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConectarARestaurante {
    pub direccion: String,
    pub id_restaurante: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConfirmarConexionEstablecida {
    pub id_restaurante: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ResponderDelRestaurante {
    pub id_pedido: i32,
    pub acepta: bool,
}

#[derive(Message)]
#[rtype(result = "ResultadoCommit")]
pub struct CommitTarjeta {
    pub id_pedido: i32,
}

pub enum ResultadoCommit {
    Exito,
    YaCommitteado,
    Fallo,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct AbortarTarjeta {
    pub id_pedido: i32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarAbortarPedido {
    pub id_pedido: i32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct FinalizarPedidoConRestaurante;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarEstadoPedido {
    pub id_pedido: i32,
    pub estado: EstadoPedido,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarCommitAlGateway {
    pub id_pedido: i32,
    pub addr_comensal: Addr<Comensal>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagoConfirmado {
    pub id_pedido: i32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Estado {
    Prepare,
    Commit,
    Abort,
}
