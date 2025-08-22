use super::mensajes::{AbortarTarjeta, CommitTarjeta, Estado, ResultadoCommit, ValidarTarjeta};
use actix::prelude::*;
use rand::Rng;
use std::collections::HashMap;

/// actor que simula un gateway de pagos y maneja el estado de las transacciones
///
/// implementa el patron two-phase commit para garantizar la consistencia
/// de las transacciones de pago. mantiene un log de estados para cada
/// transaccion identificada por su id de pedido.
pub struct Pagos {
    /// log que almacena el estado actual de cada transaccion
    /// la clave es el id del pedido y el valor es el estado actual
    log: HashMap<i32, Estado>,
}

impl Pagos {
    /// crea una nueva instancia del actor pagos
    ///
    /// inicializa el log vacio para comenzar a procesar transacciones
    pub fn new() -> Self {
        Self {
            log: HashMap::new(),
        }
    }
}

impl Default for Pagos {
    fn default() -> Self {
        Self::new()
    }
}

impl Actor for Pagos {
    type Context = Context<Self>;
}

/// maneja la validacion de la tarjeta en la fase prepare (fase 1 del commit de dos fases)
///
/// esta implementacion procesa los mensajes `ValidarTarjeta` que representan
/// la primera fase del protocolo two-phase commit. verifica si la transaccion
/// puede ser preparada o si ya existe un estado previo.
///
/// devuelve `true` si la transaccion puede proceder al commit,
/// `false` si debe ser abortada.
impl Handler<ValidarTarjeta> for Pagos {
    type Result = bool;

    fn handle(&mut self, msg: ValidarTarjeta, _ctx: &mut Self::Context) -> Self::Result {
        let id = msg.id_pedido;

        match self.log.get(&id) {
            Some(Estado::Prepare) | Some(Estado::Commit) => {
                println!("[Pagos] Ya aceptado anteriormente");
                true
            }
            Some(Estado::Abort) => {
                println!("[Pagos] Ya abortado anteriormente");
                false
            }
            None => {
                let decision = rand::rng().random_bool(0.8);
                // let decision = true;
                // println!(
                //     "[Pagos] Resultado: {}",
                //     if decision { "aceptado" } else { "rechazado" }
                // );

                if decision {
                    println!("[Pagos] aceptado para pedido {}", id);
                    self.log.insert(id, Estado::Prepare);
                    true
                } else {
                    println!("[Pagos] rechazado para pedido {}", id);
                    self.log.insert(id, Estado::Abort);
                    false
                }
            }
        }
    }
}

/// maneja el commit de la transaccion en la fase commit (fase 2 del commit de dos fases)
///
/// procesa los mensajes `CommitTarjeta` que representan la segunda fase
/// del protocolo two-phase commit cuando la decision es confirmar la transaccion.
/// solo puede ejecutarse si la transaccion previamente paso por la fase prepare.
///
/// devuelve un `ResultadoCommit` que indica el resultado de la operacion:
/// - `Exito`: la transaccion se confirmo correctamente
/// - `YaCommitteado`: la transaccion ya habia sido confirmada
/// - `Fallo`: estado invalido para realizar el commit
impl Handler<CommitTarjeta> for Pagos {
    type Result = MessageResult<CommitTarjeta>;

    fn handle(&mut self, msg: CommitTarjeta, _ctx: &mut Self::Context) -> Self::Result {
        let id = msg.id_pedido;
        let result = match self.log.get(&id) {
            Some(Estado::Prepare) => {
                self.log.insert(id, Estado::Commit);
                // println!("[Pagos] Pedido {} cobrado", id);
                ResultadoCommit::Exito
            }
            Some(Estado::Commit) => {
                // println!("[Pagos] Pedido {} ya fue committeado", id);
                ResultadoCommit::YaCommitteado
            }
            _ => {
                // println!("[Pagos] Estado inválido al hacer COMMIT del pedido {}", id);
                ResultadoCommit::Fallo
            }
        };

        MessageResult(result)
    }
}

/// maneja el abort de la transaccion en la fase abort (fase 2 del commit de dos fases)
///
/// procesa los mensajes `AbortarTarjeta` que representan la segunda fase
/// del protocolo two-phase commit cuando la decision es abortar la transaccion.
/// puede ejecutarse desde cualquier estado para garantizar la limpieza
/// de recursos y la consistencia del sistema.
///
/// no devuelve ningun valor ya que el abort siempre debe ser exitoso
/// para mantener la integridad del protocolo.
impl Handler<AbortarTarjeta> for Pagos {
    type Result = ();

    fn handle(&mut self, msg: AbortarTarjeta, _ctx: &mut Self::Context) {
        let id = msg.id_pedido;
        match self.log.get(&id) {
            Some(Estado::Prepare) => {
                // println!("[Pagos] ABORT aplicado a pedido {}", id);
                self.log.insert(id, Estado::Abort);
                // Liberar recursos, si fuera necesario
            }
            Some(Estado::Abort) => {
                // println!("[Pagos] Pedido {} ya estaba abortado", id);
            }
            _ => {
                println!("[Pagos] Estado inválido al hacer ABORT del pedido {}", id);
            }
        }
    }
}
