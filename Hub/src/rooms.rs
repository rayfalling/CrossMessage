//! In-memory online room membership.
//!
//! Persistent membership is stored in redb (`room_cursors`: a row exists for
//! every member). This structure only tracks who is connected right now, so
//! fanout does not have to consult the database.

use std::collections::HashSet;

use dashmap::DashMap;
use uuid::Uuid;

#[derive(Default)]
pub struct Rooms {
    members: DashMap<String, HashSet<Uuid>>,
    by_agent: DashMap<Uuid, HashSet<String>>,
}

impl Rooms {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&self, room: &str, agent: Uuid) {
        self.members
            .entry(room.to_string())
            .or_default()
            .insert(agent);
        self.by_agent
            .entry(agent)
            .or_default()
            .insert(room.to_string());
    }

    pub fn remove(&self, room: &str, agent: Uuid) {
        if let Some(mut set) = self.members.get_mut(room) {
            set.remove(&agent);
            if set.is_empty() {
                drop(set);
                self.members.remove_if(room, |_, set| set.is_empty());
            }
        }
        if let Some(mut set) = self.by_agent.get_mut(&agent) {
            set.remove(room);
            if set.is_empty() {
                drop(set);
                self.by_agent.remove_if(&agent, |_, set| set.is_empty());
            }
        }
    }

    pub fn remove_agent(&self, agent: Uuid) {
        let rooms: Vec<String> = self
            .by_agent
            .get(&agent)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        for room in rooms {
            self.remove(&room, agent);
        }
        self.by_agent.remove(&agent);
    }

    pub fn is_member(&self, room: &str, agent: Uuid) -> bool {
        self.members
            .get(room)
            .map(|set| set.contains(&agent))
            .unwrap_or(false)
    }

    pub fn members(&self, room: &str) -> Vec<Uuid> {
        self.members
            .get(room)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn rooms_of(&self, agent: Uuid) -> Vec<String> {
        self.by_agent
            .get(&agent)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }
}
