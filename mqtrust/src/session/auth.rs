use std::net::SocketAddr;

use mqtt_core::{
    err::server::{self, ServerError},
    v4::ConnectPacket,
    ConnectReturnCode,
};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use sheesh::{
    harness::{
        sqlite::user::SqliteHarnessUser,
        stateless::{init_stateless_sqlite_config, StatelessSessionManager},
    },
    id::DefaultIdGenerator,
    user::UserManager,
};

use sheesh::session::Session as AuthSession;

pub struct AuthManager {
    user_manager: UserManager<DefaultIdGenerator, SqliteHarnessUser>,
    session_manager: StatelessSessionManager,
}

impl AuthManager {
    pub fn new(path: &str) -> Self {
        let pool = Pool::new(SqliteConnectionManager::file(path)).unwrap();
        let (user_manager, session_manager) = init_stateless_sqlite_config(pool);

        Self {
            user_manager,
            session_manager,
        }
    }

    pub fn verify_credentials(
        &self,
        username: &str,
        pwd: &str,
        addr: SocketAddr,
    ) -> Result<AuthSession, ServerError> {
        // "user.login" may seem unintuitive, but the authmanager is utilizing StatelessSession, and therefore we do not need to hold on to a session token.
        // We are only authenticating the username / password and holding the connection.
        // If the client disconnects, they will have to provide their username and password in the connect packet.
        match self
            .user_manager
            .login(&self.session_manager, username, pwd, Some(addr.ip()))
        {
            Ok((user, _, _)) => Ok(user),
            Err(_) => Err(ServerError::new(
                server::ErrorKind::ConnectError(ConnectReturnCode::BadUsernameOrPassword),
                String::from("Client attempted to connect with invalid credentials"),
            )),
        }
    }

    pub async fn authenticate_user(
        &self,
        packet: &ConnectPacket,
        addr: SocketAddr,
    ) -> Result<AuthSession, ServerError> {
        match (packet.username(), packet.password()) {
            (Some(username), Some(password)) => {
                let password = str::from_utf8(password).unwrap();
                self.verify_credentials(username, password, addr)
            }
            _ => Err(ServerError::new(
                server::ErrorKind::ConnectError(ConnectReturnCode::BadUsernameOrPassword),
                String::from("Client attempted to connect without provided a username or password"),
            )),
        }
    }
}
