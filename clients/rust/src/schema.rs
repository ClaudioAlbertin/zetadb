//! Creating keyspaces and indexes.

use std::future::IntoFuture;

use zeta_core::IndexDef;

use crate::{Call, Client, raw, timeout};

impl Client {
    /// Create a keyspace, with the indexes added to it before it is awaited:
    ///
    /// ```no_run
    /// # async fn f(db: zeta_client::Client) -> Result<(), zeta_client::Error> {
    /// db.create_keyspace("users").unique_index("email").index("status").await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Creating one that exists with the same definition succeeds.
    pub fn create_keyspace(&self, name: impl Into<String>) -> CreateKeyspace {
        CreateKeyspace {
            raw: self.raw.clone(),
            name: name.into(),
            indexes: Vec::new(),
            changes: None,
        }
    }

    /// Add an index to a keyspace. It starts empty: records already there are
    /// not in it until they are given keys in it, with
    /// [`Client::add_index_keys`].
    pub fn create_index(
        &self,
        keyspace: impl Into<String>,
        name: impl Into<String>,
    ) -> CreateIndex {
        CreateIndex {
            raw: self.raw.clone(),
            keyspace: keyspace.into(),
            index: IndexDef::new(name, false),
        }
    }
}

/// A keyspace to create: see [`Client::create_keyspace`].
#[must_use = "nothing is created until this is awaited"]
pub struct CreateKeyspace {
    raw: raw::Client,
    name: String,
    indexes: Vec<IndexDef>,
    changes: Option<bool>,
}

impl CreateKeyspace {
    timeout!(raw);

    /// With an index in which any number of records can have the same key. An
    /// index holds additional keys of a keyspace's records under a name,
    /// which says what the keys are: `status`, for example.
    pub fn index(mut self, name: impl Into<String>) -> Self {
        self.indexes.push(IndexDef::new(name, false));
        self
    }

    /// With an index in which only one record can have a key. Its keys find
    /// a record in [`Client::get`].
    pub fn unique_index(mut self, name: impl Into<String>) -> Self {
        self.indexes.push(IndexDef::new(name, true));
        self
    }

    /// Whether it keeps a change feed, for [`Client::subscribe`]. Unset, the
    /// cluster's default decides, which is to keep one.
    pub fn change_feed(mut self, keep: bool) -> Self {
        self.changes = Some(keep);
        self
    }
}

impl IntoFuture for CreateKeyspace {
    type Output = Result<(), crate::Error>;
    type IntoFuture = Call<()>;

    fn into_future(self) -> Call<()> {
        Box::pin(async move {
            let created = self
                .raw
                .create_keyspace_with(&self.name, &self.indexes, self.changes);
            Ok(created.await?)
        })
    }
}

/// An index to create: see [`Client::create_index`].
#[must_use = "nothing is created until this is awaited"]
pub struct CreateIndex {
    raw: raw::Client,
    keyspace: String,
    index: IndexDef,
}

impl CreateIndex {
    timeout!(raw);

    /// Only one record can have a key in it.
    pub fn unique(mut self) -> Self {
        self.index.unique = true;
        self
    }
}

impl IntoFuture for CreateIndex {
    type Output = Result<(), crate::Error>;
    type IntoFuture = Call<()>;

    fn into_future(self) -> Call<()> {
        Box::pin(async move { Ok(self.raw.create_index(&self.keyspace, &self.index).await?) })
    }
}
