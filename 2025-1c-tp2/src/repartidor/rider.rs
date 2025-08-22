use crate::repartidor::mensajes::{
    AceptarOrden, EnviarIdentificacion, NuevaOrden, OrdenAEntregar, OrdenCancelada,
    PedidoEntregado, PedidoRetirado, PosicionActualizada,
};
use crate::repartidor::rider_sender::RiderSender;
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use std::time::Duration;

pub enum RiderState {
    Available,
    Recharging,
    DeliveringOrder,
    EnRouteToRestaurant,
    OrderCanceled,
}

pub struct Rider {
    pub sender: Addr<RiderSender>,
    pub id: String,
    pub user_id: String,
    pub x: i32,
    pub y: i32,
    pub order_id: Option<String>,
    pub state: RiderState,
}

impl Rider {
    pub fn new(sender: Addr<RiderSender>, x: i32, y: i32, user_id: String) -> Self {
        Self {
            sender,
            id: "".to_string(),
            user_id,
            x,
            y,
            order_id: None,
            state: RiderState::Available,
        }
    }
}

impl Actor for Rider {
    type Context = Context<Self>;
}

impl Handler<NuevaOrden> for Rider {
    type Result = ();

    fn handle(&mut self, msg: NuevaOrden, _ctx: &mut Self::Context) {
        let acepto = rand::random::<bool>();

        if self.puedo_aceptar() && acepto {
            println!("Acepto la orden: {}", msg.order_id);
            let aceptar_orden = AceptarOrden {
                order_id: msg.order_id,
                rider_id: self.user_id.clone(),
            };
            self.sender.do_send(aceptar_orden);
        }
    }
}

impl Handler<OrdenAEntregar> for Rider {
    type Result = ();

    fn handle(&mut self, msg: OrdenAEntregar, _ctx: &mut Self::Context) {
        println!(
            "En camino a retirar la Orden {} al restaurante",
            msg.order_id
        );
        self.order_id = Option::from(msg.order_id.clone());
        self.retirar_pedido_del_restaurante(msg, _ctx);
    }
}

impl Handler<EnviarIdentificacion> for Rider {
    type Result = ();

    fn handle(&mut self, mut msg: EnviarIdentificacion, _ctx: &mut Self::Context) {
        self.id = msg.user_ip.clone();
        msg.user_id = self.user_id.clone();
        msg.x = self.x as i64;
        msg.y = self.y as i64;
        self.sender.do_send(msg);
    }
}

impl Handler<OrdenCancelada> for Rider {
    type Result = ();

    fn handle(&mut self, _msg: OrdenCancelada, _ctx: &mut Self::Context) {
        self.order_id = None;
        self.state = RiderState::OrderCanceled;
    }
}

impl Rider {
    fn _calcular_tiempo_viaje_segundos(
        origen_x: i32,
        origen_y: i32,
        destino_x: i32,
        destino_y: i32,
    ) -> u64 {
        let dist_x = (origen_x - destino_x).abs();
        let dist_y = (origen_y - destino_y).abs();
        let distancia_total = (dist_x + dist_y) as u64;

        const VELOCIDAD_BASE: u64 = 2;
        const FACTOR_TIEMPO_EXTRA: u64 = 1;

        let tiempo_recorrido_inicial_secs = distancia_total / VELOCIDAD_BASE;

        let tiempo_estimado_total = tiempo_recorrido_inicial_secs * FACTOR_TIEMPO_EXTRA;

        if tiempo_estimado_total == 0 {
            1
        } else {
            tiempo_estimado_total
        }
    }

    fn actualizar_posicion(&mut self, x: i32, y: i32, _ctx: &mut Context<Self>) {
        // Actualizar posición
        self.x = x;
        self.y = y;

        println!(" Actualizando posición a ({}, {})", self.x, self.y);

        let posicion_actualizada = PosicionActualizada {
            rider_id: self.user_id.clone(),
            x: self.x,
            y: self.y,
        };

        self.sender.do_send(posicion_actualizada);
    }

    /* fn comenzar_recorrido(&mut self, orden: OrdenAEntregar, ctx: &mut Context<Self>) {
        // Enviar actualización de posición
        println!("[Rider] Comienzo el recorrido");
        self.order_id = Option::from(orden.order_id.clone());
        self.retirar_pedido_del_restaurante(orden, ctx);
    }*/

    fn recargar_energias(&mut self, segundos: u64, ctx: &mut Context<Self>) {
        println!(
            "recargando energias por {} segundos... (no acepto ordenes)",
            segundos
        );

        self.state = RiderState::Recharging;

        ctx.run_later(Duration::from_secs(segundos), |act, _ctx| {
            println!("energias recargadas! Vuelvo a estar disponible");
            act.state = RiderState::Available;
        });
    }

    fn retirar_pedido_del_restaurante(&mut self, orden: OrdenAEntregar, ctx: &mut Context<Self>) {
        let tiempo_estimado_de_llegada =
            Self::_calcular_tiempo_viaje_segundos(self.x, self.y, orden.x_resto, orden.y_resto);

        if self.se_cancelo_la_orden() {
            self.prepararme_para_nueva_orden();
            return;
        }

        self.state = RiderState::EnRouteToRestaurant;
        println!("en camino al restaurante");

        ctx.run_later(
            Duration::from_secs(tiempo_estimado_de_llegada),
            move |act, ctx| {
                if act.se_cancelo_la_orden() {
                    act.prepararme_para_nueva_orden();
                    return;
                }
                println!("llegue al restaurante");
                act.actualizar_posicion(orden.x_resto, orden.y_resto, ctx);
                act.retire_el_pedido(orden, ctx);
            },
        );
    }

    fn llevar_pedido_al_cliente(&mut self, orden: OrdenAEntregar, ctx: &mut Context<Self>) {
        let tiempo_estimado_de_llegada =
            Self::_calcular_tiempo_viaje_segundos(self.x, self.y, orden.x_dest, orden.y_dest);

        if self.se_cancelo_la_orden() {
            self.prepararme_para_nueva_orden();
            return;
        }

        self.state = RiderState::DeliveringOrder;
        println!("en camino, llevando pedido!");

        ctx.run_later(
            Duration::from_secs(tiempo_estimado_de_llegada),
            move |act, ctx| {
                if act.se_cancelo_la_orden() {
                    act.prepararme_para_nueva_orden();
                    return;
                }
                println!(" llegue a mi destino!");
                act.actualizar_posicion(orden.x_dest, orden.y_dest, ctx);
                act.informar_pedido_entregado(orden, ctx);
                act.recargar_energias(10, ctx);
            },
        );
    }

    fn informar_pedido_entregado(&mut self, orden: OrdenAEntregar, _ctx: &mut Context<Self>) {
        // println!(
        //     "[Rider {}] estoy informando que finalice mi entrega!",
        //     self.user_id
        // );

        let pedido_entregado = PedidoEntregado {
            rider_id: self.user_id.clone(),
            order_id: orden.order_id.clone(),
        };
        self.sender.do_send(pedido_entregado);
    }

    fn retire_el_pedido(&mut self, orden: OrdenAEntregar, ctx: &mut Context<Self>) {
        // println!(
        //     "[Rider {}] ¡Le aviso al restaurante que retiré el pedido!",
        //     self.user_id
        // );

        let pedido_retirado = PedidoRetirado {
            rider_id: self.user_id.clone(),
            order_id: orden.order_id.clone(),
        };
        self.sender.do_send(pedido_retirado);

        self.llevar_pedido_al_cliente(orden, ctx);
    }

    fn puedo_aceptar(&mut self) -> bool {
        matches!(self.state, RiderState::Available)
    }

    fn se_cancelo_la_orden(&mut self) -> bool {
        matches!(self.state, RiderState::OrderCanceled)
    }

    fn prepararme_para_nueva_orden(&mut self) {
        println!("me cancelaron la orden, vuelvo a estar disponible");
        self.state = RiderState::Available;
    }
}
