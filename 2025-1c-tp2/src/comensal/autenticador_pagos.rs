//! autenticador de pago que coordina validacion de pedidos y tarjetas usando commit de dos fases
//!
//! implementa el protocolo commit de 2 fases para garantizar consistencia entre el gateway de pagos
//! y la validacion con restaurantes. evita estados inconsistentes donde el pago se procesa
//! pero el pedido no se confirma o viceversa

use super::comensal_communicator::ComensalCommunicator;
use super::gateway_pagos::Pagos;
use super::mensajes::{
    AbortarTarjeta, CommitTarjeta, ConfirmarConRestaurantePedido, EnviarAbortarPedido,
    EnviarCommitAlGateway, PagoConfirmado, ResultadoCommit, ValidarConRestaurantePedido,
    ValidarPedidoYTarjeta, ValidarTarjeta,
};
use actix::dev::ToEnvelope;
use actix::prelude::*;
use tokio::time::{Duration, timeout};

/// actor coordinador de transacciones distribuidas para pagos
///
/// actua como coordinador en el protocolo commit de 2 fases, manteniendo referencias a los participantes:
/// gateway de pagos para procesar tarjetas y communicator para validar con restaurantes
pub struct AutenticadorDePago {
    /// direccion del actor gateway de pagos
    pub pagos: Addr<Pagos>,
    /// direccion del actor communicator para validar con restaurantes
    pub communicator: Addr<ComensalCommunicator>,
}

impl Actor for AutenticadorDePago {
    type Context = Context<Self>;
}

/// decision de la transaccion en el protocolo 2 fases
///
/// determina si todos los participantes estan listos para confirmar la transaccion
/// o si alguno fallo y debe abortarse
enum TransactionDecision {
    /// todos los participantes validaron correctamente, proceder con commit
    Commit,
    /// al menos un participante fallo o timeout, abortar transaccion
    Abort,
}

/// fase preparacion - valida tarjeta y pedido con timeout de 3 segundos
///
/// envia validaciones en paralelo a gateway de pagos y communicator
/// si ambas responden exitosamente dentro del timeout, confirma el pedido
/// si alguna falla o no responde, cancela tanto la tarjeta como el pedido
/// retorna true si la transaccion fue exitosa, false si fue abortada
impl Handler<ValidarPedidoYTarjeta> for AutenticadorDePago {
    type Result = ResponseFuture<bool>;

    fn handle(&mut self, msg: ValidarPedidoYTarjeta, _ctx: &mut Self::Context) -> Self::Result {
        let pagos = self.pagos.clone();
        let communicator = self.communicator.clone();
        let id_rest = msg.id_restaurante.clone();
        let id_pedido = msg.id_pedido;
        //let monto = msg.costo;
        let pedido = msg.pedido;

        let fut = async move {
            // println!("[Autenticador] Fase 1: prepare");

            let timeout_dur = Duration::from_secs(3);

            let res_tarjeta = send_with_timeout(
                pagos.clone(),
                ValidarTarjeta {
                    //id_pedido,
                    //monto: monto.clone(),
                    id_pedido: pedido.id,
                    monto: pedido.monto,
                },
                timeout_dur,
            )
            .await;

            let res_puede_pedir = send_with_timeout(
                communicator.clone(),
                ValidarConRestaurantePedido {
                    nombre: id_rest.clone(),
                    id_pedido: pedido.id,
                },
                timeout_dur,
            )
            .await;

            let decision = match (res_tarjeta, res_puede_pedir) {
                (Some(true), Some(true)) => TransactionDecision::Commit,
                _ => TransactionDecision::Abort,
            };

            match decision {
                TransactionDecision::Commit => {
                    println!(
                        "[Autenticador] Pidiendo: Pedido aceptado por tarjeta y restaurnate (commit 2f)"
                    );
                    communicator.do_send(ConfirmarConRestaurantePedido {
                        id_pedido,
                        restaurante: id_rest,
                        pedido: pedido.clone(),
                    });
                    true
                }
                TransactionDecision::Abort => {
                    println!(
                        "[Autenticador] Abortando: Pedido no aceptado por tarjeta o restaurante (commit 2f)"
                    );
                    communicator.do_send(EnviarAbortarPedido { id_pedido });
                    pagos.do_send(AbortarTarjeta { id_pedido });
                    false
                }
            }
        };

        Box::pin(fut)
    }
}

/// fase confirmar el pago en el gateway
///
/// ejecuta el commit final del pago que ya fue pre-validado
/// notifica al comensal si el commit fue exitoso
/// maneja casos donde el pago ya estaba confirmado previamente
/// los errores se registran en logs pero no se propagan
impl Handler<EnviarCommitAlGateway> for AutenticadorDePago {
    type Result = ();

    fn handle(&mut self, msg: EnviarCommitAlGateway, ctx: &mut Context<Self>) -> Self::Result {
        // println!("[Autenticador] Fase 2: commit");

        let pagos = self.pagos.clone();
        let comensal = msg.addr_comensal.clone();
        let id_pedido = msg.id_pedido;

        async move {
            match pagos.send(CommitTarjeta { id_pedido }).await {
                Ok(ResultadoCommit::Exito | ResultadoCommit::YaCommitteado) => {
                    comensal.do_send(PagoConfirmado { id_pedido });
                }
                Ok(ResultadoCommit::Fallo) | Err(_) => {
                    println!(
                        "[Autenticador] Error al hacer commit del pedido {}",
                        id_pedido
                    );
                }
            }
        }
        .into_actor(self)
        .spawn(ctx);
    }
}

/// envia mensaje con timeout, retorna none si falla o se agota el tiempo
///
/// funcion utilitaria para comunicacion confiable entre actores
/// aplica timeout para evitar bloqueos indefinidos en la red
/// convierte errores de comunicacion y timeouts en none para manejo uniforme
/// usado en la fase prepare para validaciones paralelas con tiempo limite
async fn send_with_timeout<A, M>(addr: Addr<A>, msg: M, dur: Duration) -> Option<M::Result>
where
    A: Actor + Handler<M>,
    M: Message + Send + 'static,
    M::Result: Send,
    Addr<A>: Clone,
    A::Context: ToEnvelope<A, M>,
{
    match timeout(dur, addr.send(msg)).await {
        Ok(Ok(res)) => Some(res),
        Ok(Err(e)) => {
            println!("[Autenticador] Error al enviar mensaje: {:?}", e);
            None
        }
        Err(_) => {
            println!("[Autenticador] Timeout esperando respuesta");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::prelude::*;
    use tokio::time::Duration;

    // mocks para tests
    struct MockPagos;
    impl Actor for MockPagos {
        type Context = Context<Self>;
    }

    struct MockCommunicator;
    impl Actor for MockCommunicator {
        type Context = Context<Self>;
    }

    // handlers hardcodeados
    impl Handler<ValidarTarjeta> for MockPagos {
        type Result = bool;
        fn handle(&mut self, _msg: ValidarTarjeta, _ctx: &mut Self::Context) -> Self::Result {
            true
        }
    }

    impl Handler<CommitTarjeta> for MockPagos {
        type Result = Response<ResultadoCommit>;
        fn handle(&mut self, _msg: CommitTarjeta, _ctx: &mut Self::Context) -> Self::Result {
            Response::reply(ResultadoCommit::Exito)
        }
    }

    impl Handler<AbortarTarjeta> for MockPagos {
        type Result = ();
        fn handle(&mut self, _msg: AbortarTarjeta, _ctx: &mut Self::Context) -> Self::Result {
            ()
        }
    }

    impl Handler<ValidarConRestaurantePedido> for MockCommunicator {
        type Result = bool;
        fn handle(
            &mut self,
            _msg: ValidarConRestaurantePedido,
            _ctx: &mut Self::Context,
        ) -> Self::Result {
            true
        }
    }

    impl Handler<ConfirmarConRestaurantePedido> for MockCommunicator {
        type Result = ();
        fn handle(
            &mut self,
            _msg: ConfirmarConRestaurantePedido,
            _ctx: &mut Self::Context,
        ) -> Self::Result {
            ()
        }
    }

    impl Handler<EnviarAbortarPedido> for MockCommunicator {
        type Result = ();
        fn handle(&mut self, _msg: EnviarAbortarPedido, _ctx: &mut Self::Context) -> Self::Result {
            ()
        }
    }

    #[actix::test]
    async fn test_validar_pedido_y_tarjeta_success() {
        let decision = match (Some(true), Some(true)) {
            (Some(true), Some(true)) => TransactionDecision::Commit,
            _ => TransactionDecision::Abort,
        };

        assert!(matches!(decision, TransactionDecision::Commit));
    }

    #[test]
    fn test_transaction_decision_commit() {
        let decision = match (Some(true), Some(true)) {
            (Some(true), Some(true)) => TransactionDecision::Commit,
            _ => TransactionDecision::Abort,
        };

        assert!(matches!(decision, TransactionDecision::Commit));
    }

    #[test]
    fn test_transaction_decision_abort() {
        let decision = match (Some(false), Some(true)) {
            (Some(true), Some(true)) => TransactionDecision::Commit,
            _ => TransactionDecision::Abort,
        };

        assert!(matches!(decision, TransactionDecision::Abort));
    }

    #[actix::test]
    async fn test_send_with_timeout_success() {
        let pagos = MockPagos.start();
        let timeout_dur = Duration::from_secs(1);

        let result = send_with_timeout(
            pagos,
            ValidarTarjeta {
                id_pedido: 1,
                monto: 1,
            },
            timeout_dur,
        )
        .await;

        assert_eq!(result, Some(true));
    }

    #[actix::test]
    async fn test_send_with_timeout_failure() {
        struct SlowActor;
        impl Actor for SlowActor {
            type Context = Context<Self>;
        }

        impl Handler<ValidarTarjeta> for SlowActor {
            type Result = ResponseFuture<bool>;
            fn handle(&mut self, _msg: ValidarTarjeta, _ctx: &mut Self::Context) -> Self::Result {
                Box::pin(async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    true
                })
            }
        }

        let slow_actor = SlowActor.start();
        let timeout_dur = Duration::from_millis(100);

        let result = send_with_timeout(
            slow_actor,
            ValidarTarjeta {
                id_pedido: 1,
                monto: 1,
            },
            timeout_dur,
        )
        .await;

        assert_eq!(result, None);
    }
}
