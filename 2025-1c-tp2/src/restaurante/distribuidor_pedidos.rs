use super::mensajes::{
    ActualizarEstado, ActualizarEstadoPedido, ComunicarCancelacionPedido,
    ComunicarDireccionDistrbuidor, ConectarACoordinador, ConexionFallida, SolicitarRepartidor,
};
use crate::common::protocolo::EstadoPedido;
use crate::restaurante::pedido::Pedido;
use crate::restaurante::restaurant_sender::RestauranteSender;
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use actix_rt::System;
use std::collections::HashMap;
use std::time::Duration;

pub struct DistribuidorPedidos {
    pub addr_communicator: Addr<RestauranteSender>,
    pub pedidos_en_curso: HashMap<i32, Addr<Pedido>>,
    pub coordinator_address: String,
    pub intentos_conexion: usize,
}

impl DistribuidorPedidos {
    pub fn new(addr: Addr<RestauranteSender>, coordinator_addresses: String) -> Self {
        Self {
            addr_communicator: addr,
            pedidos_en_curso: HashMap::new(),
            coordinator_address: coordinator_addresses,
            intentos_conexion: 0,
        }
    }

    fn connectar_coordinador(
        addr_comunicator: Addr<RestauranteSender>,
        coordinator_address: String,
        distribuidor_addr: Addr<DistribuidorPedidos>,
    ) {
        addr_comunicator.do_send(ConectarACoordinador {
            direccion: coordinator_address,
            distribuidor_addr,
        });
    }

    fn validar_estado_pedido_entregado(&mut self, msg: &ActualizarEstadoPedido) {
        if msg.estado == EstadoPedido::Entregado || msg.estado == EstadoPedido::Fallido {
            println!("[Pedido {}], eliminando de pedidos en curso", msg.id_pedido);
            self.pedidos_en_curso.remove(&msg.id_pedido);
        }
    }

    fn enviar_actualizacion_de_estado_al_pedido(&mut self, msg: &ActualizarEstadoPedido) {
        if let Some(pedido) = self.pedidos_en_curso.get(&msg.id_pedido) {
            pedido.do_send(ActualizarEstado {
                estado: msg.estado.clone(),
            });
        }
    }

    fn broadcast_pedidos_fallados(&mut self, _ctx: &mut Context<Self>) {
        for (id, addr) in self.pedidos_en_curso.iter() {
            println!("Marcando pedido {} como fallido", id);
            addr.do_send(ComunicarCancelacionPedido {
                estado: EstadoPedido::Fallido,
            });
        }

        self.pedidos_en_curso.clear();
    }
}

impl Actor for DistribuidorPedidos {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        let distribuidor_addr = ctx.address();
        let coordinator_address = self.coordinator_address.clone();
        let addr_communicator = self.addr_communicator.clone();
        DistribuidorPedidos::connectar_coordinador(
            addr_communicator.clone(),
            coordinator_address.clone(),
            distribuidor_addr.clone(),
        );

        addr_communicator.do_send(ComunicarDireccionDistrbuidor {
            direccion: distribuidor_addr,
        });
    }
}

impl Handler<ConexionFallida> for DistribuidorPedidos {
    type Result = ();

    fn handle(&mut self, _msg: ConexionFallida, ctx: &mut Self::Context) {
        self.intentos_conexion += 1;

        let max_reintentos = 2;

        if self.intentos_conexion > max_reintentos {
            println!(
                "Se alcanzó el máximo de reintentos (\
                {max_reintentos}). Repartidores no disponibles."
            );
            self.broadcast_pedidos_fallados(ctx);
            System::current().stop();
            return;
        }

        println!(
            "Falló la conexión. Reintentando en 5 segundos... (intento {}/{})",
            self.intentos_conexion, max_reintentos
        );

        let distribuidor_addr = ctx.address();
        let coordinator_address = self.coordinator_address.clone();
        let addr_communicator = self.addr_communicator.clone();

        ctx.run_later(Duration::from_secs(5), move |_actor, _ctx| {
            DistribuidorPedidos::connectar_coordinador(
                addr_communicator,
                coordinator_address,
                distribuidor_addr,
            );
        });
    }
}

impl Handler<SolicitarRepartidor> for DistribuidorPedidos {
    type Result = ();

    fn handle(&mut self, msg: SolicitarRepartidor, _ctx: &mut Self::Context) {
        println!("Solicitando repartidor para pedido {}", msg.pedido.id);

        self.pedidos_en_curso
            .insert(msg.pedido.id, msg.pedido_dir.clone());

        self.addr_communicator.do_send(SolicitarRepartidor {
            pedido_dir: msg.pedido_dir,
            pedido: msg.pedido,
            restaurante_info: msg.restaurante_info,
            ip_coordinador: self.coordinator_address.clone(),
            id_cliente: msg.id_cliente,
        });
    }
}

impl Handler<ActualizarEstadoPedido> for DistribuidorPedidos {
    type Result = ();

    fn handle(&mut self, msg: ActualizarEstadoPedido, _ctx: &mut Context<Self>) {
        self.enviar_actualizacion_de_estado_al_pedido(&msg);
        self.validar_estado_pedido_entregado(&msg);
    }
}
