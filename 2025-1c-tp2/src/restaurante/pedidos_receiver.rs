use super::distribuidor_pedidos::DistribuidorPedidos;
use super::mensajes::{
    AbortarPedido, ComunicarDireccionPedidosReceiver, CrearNuevoPedido, DestruirPedido,
    FinalizarPedido, ObtenerIdPedido, ObtenerIdPedidoDeCliente, ResponderSolicitudPedir,
    ValidarPedido,
};
use super::pedido::Pedido;
use crate::common::protocolo::{EstadoPedido, PedidoStruct, RestauranteStruct};
use crate::restaurante::restaurant_sender::RestauranteSender;
use actix::{Actor, Addr, AsyncContext, Context, Handler, ResponseFuture};
use rand::Rng;
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Estado {
    Prepare,
    Commit,
    Abort,
}

// Coordinador que recibe todos los pedidos y crea actores individuales
pub struct PedidosReceiver {
    distribuidor: Addr<DistribuidorPedidos>,
    estados: HashMap<i32, Estado>, // nuevo campo
    pedidos_en_curso: HashMap<String, Addr<Pedido>>,
    restaurante_info: RestauranteStruct,
    addr_sender: Addr<RestauranteSender>,
}

impl Actor for PedidosReceiver {
    type Context = Context<Self>;
    fn started(&mut self, ctx: &mut Self::Context) {
        let addr = ctx.address();

        self.addr_sender.do_send(ComunicarDireccionPedidosReceiver {
            direccion: addr.clone(),
        });
    }
}

impl PedidosReceiver {
    pub fn new(
        distribuidor: Addr<DistribuidorPedidos>,
        ubicacion: (i32, i32),
        ip_addr: String,
        addr_sender: Addr<RestauranteSender>,
    ) -> Self {
        Self {
            distribuidor,
            estados: HashMap::new(),
            pedidos_en_curso: HashMap::new(),
            restaurante_info: RestauranteStruct { ubicacion, ip_addr },
            addr_sender,
        }
    }
}

impl Handler<ValidarPedido> for PedidosReceiver {
    type Result = bool;

    fn handle(&mut self, msg: ValidarPedido, _ctx: &mut Self::Context) -> Self::Result {
        match self.estados.get(&msg.id_pedido) {
            Some(Estado::Prepare) | Some(Estado::Commit) => {
                println!("[PedidosReceiver] Ya aceptado anteriormente");
                true
            }
            Some(Estado::Abort) => {
                println!("[PedidosReceiver] Ya abortado anteriormente");
                false
            }
            None => {
                let aceptar = rand::rng().random_bool(0.9);
                println!("¿Aceptar pedido {}? {}", msg.id_pedido, aceptar);

                self.estados.insert(msg.id_pedido, Estado::Prepare);

                msg.communicator_addr.do_send(ResponderSolicitudPedir {
                    respuesta: aceptar,
                    id_pedido: msg.id_pedido,
                    id_cliente: msg.id_cliente,
                    request_id: msg.request_id,
                });

                aceptar
            }
        }
    }
}

impl Handler<CrearNuevoPedido> for PedidosReceiver {
    type Result = ();

    fn handle(&mut self, msg: CrearNuevoPedido, ctx: &mut Self::Context) -> Self::Result {
        match self.estados.get(&msg.id_pedido) {
            Some(Estado::Prepare) => {
                println!("Confirmando pedido {}", msg.id_pedido);
                self.estados.insert(msg.id_pedido, Estado::Commit);
                let pedido_struct = PedidoStruct {
                    x: msg.x_pedido,
                    y: msg.y_pedido,
                    monto: msg.monto,
                    id: msg.id_pedido,
                };
                let pedido_actor = Pedido {
                    id_cliente: msg.id_cliente.clone(),
                    coordinador: ctx.address(),
                    //id_pedido: msg.id_pedido,
                    distribuidor: self.distribuidor.clone(),
                    addr_communicator: msg.communicator_addr.clone(),
                    //x_coord: msg.x_pedido,
                    //y_coord: msg.y_pedido,
                    pedido: pedido_struct,
                    restaurante_info: self.restaurante_info.clone(),
                    reintentos_de_repartidor: 0,
                    estado: EstadoPedido::Inicializado,
                };
                let addr_pedido = pedido_actor.start();
                self.pedidos_en_curso
                    .insert(msg.id_cliente.clone(), addr_pedido);
            }
            Some(estado) => {
                println!(
                    "No se puede confirmar pedido {}, ya está en estado {:?}",
                    msg.id_pedido, estado
                );
            }
            None => {
                println!(
                    "No se recibió prepare para pedido {}, ignorando commit",
                    msg.id_pedido
                );
            }
        }
    }
}

impl Handler<AbortarPedido> for PedidosReceiver {
    type Result = ();

    fn handle(&mut self, msg: AbortarPedido, _: &mut Self::Context) -> Self::Result {
        match self.estados.get(&msg.id_pedido) {
            Some(Estado::Prepare) => {
                println!("Abortando pedido {}", msg.id_pedido);
                self.estados.insert(msg.id_pedido, Estado::Abort);
            }
            Some(estado) => {
                println!(
                    "No se puede abortar pedido {}, ya está en estado {:?}",
                    msg.id_pedido, estado
                );
            }
            None => {
                println!(
                    "No se recibió prepare para pedido {}, ignorando abort",
                    msg.id_pedido
                );
            }
        }
    }
}

impl Handler<DestruirPedido> for PedidosReceiver {
    type Result = ();

    fn handle(&mut self, msg: DestruirPedido, _: &mut Self::Context) -> Self::Result {
        if let Some(actor) = self.pedidos_en_curso.remove(&msg.id_cliente) {
            actor.do_send(FinalizarPedido);
        } else {
            println!(
                "No se encontró el pedido para el cliente {}",
                msg.id_cliente
            );
        }
    }
}

impl Handler<ObtenerIdPedidoDeCliente> for PedidosReceiver {
    type Result = ResponseFuture<Option<i32>>;

    fn handle(&mut self, msg: ObtenerIdPedidoDeCliente, _: &mut Self::Context) -> Self::Result {
        if let Some(addr_pedido) = self.pedidos_en_curso.get(&msg.id_cliente) {
            let pedido_addr = addr_pedido.clone();
            Box::pin(async move {
                match pedido_addr.send(ObtenerIdPedido {}).await {
                    Ok(id_pedido) => Some(id_pedido),
                    Err(_) => {
                        eprintln!("Falló la comunicación con el actor Pedido");
                        None
                    }
                }
            })
        } else {
            Box::pin(async { None })
        }
    }
}
