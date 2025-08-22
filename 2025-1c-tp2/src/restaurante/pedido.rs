use super::distribuidor_pedidos::DistribuidorPedidos;
use super::mensajes::{
    ActualizarEstado, ActualizarEstadoPedido, ComunicarCancelacionPedido, FinalizarPedido,
    ObtenerIdPedido, SolicitarRepartidor,
};
use super::pedidos_receiver::PedidosReceiver;
use crate::common::protocolo::{EstadoPedido, PedidoStruct, RestauranteStruct};
use crate::restaurante::restaurant_sender::RestauranteSender;
use actix::ActorContext;
use actix::AsyncContext;
use actix::{Actor, Context};
use actix::{Addr, Handler};
use std::time::Duration;

// Actor que representa cada pedido
pub struct Pedido {
    pub id_cliente: String,
    pub coordinador: Addr<PedidosReceiver>,
    pub distribuidor: Addr<DistribuidorPedidos>,
    pub addr_communicator: Addr<RestauranteSender>,
    pub pedido: PedidoStruct,
    pub restaurante_info: RestauranteStruct,
    pub reintentos_de_repartidor: i32,
    pub estado: EstadoPedido,
}

impl Actor for Pedido {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!(
            "[PedidoActor] Pedido {} creado para cliente {}",
            self.pedido.id, self.id_cliente
        );

        // 1. Preparando
        println!("[Pedido {}] Preparando pedido", self.pedido.id);
        ctx.address().do_send(ActualizarEstado {
            estado: EstadoPedido::PreparandoPedidoEnRestaurante,
        });
        self.actualizar_estado(EstadoPedido::PreparandoPedidoEnRestaurante);

        // 2. Luego de 3 segundos, marcar como listo
        ctx.run_later(Duration::from_secs(3), |actor, ctx| {
            println!(
                "[Pedido {}] Pedido listo para retirar por repartidor",
                actor.pedido.id
            );
            actor.actualizar_estado(EstadoPedido::PedidoListoParaSolicitarRepartidor);
            // 3. Enviar al distribuidor
            println!("[Pedido {}] Solicitando reparitdor", actor.pedido.id);
            actor.enviar_pedido_al_distribuidor(ctx);
        });
    }
}

impl Pedido {
    fn crear_mensaje_solicitar_repartidor(&self, ctx: &mut Context<Pedido>) -> SolicitarRepartidor {
        SolicitarRepartidor {
            pedido_dir: ctx.address(),
            pedido: self.pedido.clone(),
            restaurante_info: self.restaurante_info.clone(),
            ip_coordinador: "".to_string(),
            id_cliente: self.id_cliente.clone(),
        }
    }

    fn actualizar_estado(&mut self, estado: EstadoPedido) {
        self.estado = estado.clone();
        self.addr_communicator.do_send(ActualizarEstadoPedido {
            id_cliente: self.id_cliente.clone(),
            id_pedido: self.pedido.id,
            estado,
        });
    }

    fn enviar_pedido_al_distribuidor(&mut self, ctx: &mut Context<Pedido>) {
        self.distribuidor
            .do_send(self.crear_mensaje_solicitar_repartidor(ctx));
    }
}

impl Handler<FinalizarPedido> for Pedido {
    type Result = ();

    fn handle(&mut self, _msg: FinalizarPedido, ctx: &mut Context<Self>) -> Self::Result {
        println!("[Pedido] Finalizando pedido {}", self.pedido.id);
        ctx.stop();
    }
}

impl Handler<ActualizarEstado> for Pedido {
    type Result = ();

    fn handle(&mut self, msg: ActualizarEstado, _ctx: &mut Context<Self>) {
        self.estado = msg.estado.clone();
    }
}

impl Handler<ComunicarCancelacionPedido> for Pedido {
    type Result = ();

    fn handle(&mut self, msg: ComunicarCancelacionPedido, _ctx: &mut Context<Self>) {
        self.actualizar_estado(msg.estado);
    }
}

impl Handler<ObtenerIdPedido> for Pedido {
    type Result = i32;

    fn handle(&mut self, _msg: ObtenerIdPedido, _ctx: &mut Self::Context) -> Self::Result {
        self.pedido.id
    }
}
