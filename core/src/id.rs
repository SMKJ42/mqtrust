use core::ops::{BitAnd, BitOrAssign, BitXorAssign};

#[cfg(feature = "bitpack")]
use core::ops::Shr;

/// Creates a persistant storage for packet id's for QoS 2,
/// and iterates through packet Id's for packets of QoS 1.
///
/// When the "bitpack" feature, utilizes each bit as a flag to indicate if the Id is currently
/// in use. This creates come overhead for compute time, but saves on memory.
///
/// Clients are allotted all even numbers to u16::MAX, while Brokers are allocated odd numbers.
///
#[derive(Debug, Clone)]
pub struct IdGenerator {
    last: u16,
    #[cfg(feature = "bitpack")]
    pub id_table: [u8; u16::MAX as usize / 8 + 1],
    #[cfg(not(feature = "bitpack"))]
    pub id_table: [u8; u16::MAX as usize + 1],
}

impl IdGenerator {
    pub fn new(_type: IdGenType) -> Self {
        let last = if _type == IdGenType::Client {
            u16::MAX
        } else {
            u16::MAX - 1
        };
        Self {
            last,
            #[cfg(feature = "bitpack")]
            id_table: [0; u16::MAX as usize / 8 + 1],
            #[cfg(not(feature = "bitpack"))]
            id_table: [0; u16::MAX as usize + 1],
        }
    }

    /// registers an Id as available.
    pub fn free_id(&mut self, id: u16) {
        let target_byte: u16 = target_byte(id);
        let target_bit = target_bit(id);
        self.id_table[target_byte as usize].bitxor_assign(target_bit);
    }

    /// Returns the next available Id and marks the current Id as taken
    pub fn next_id(&mut self) -> Option<u16> {
        self.get_next_id().inspect(|&idx| {
            self.register(idx);
        })
    }

    fn get_next_id(&mut self) -> Option<u16> {
        let mut curr_id = checked_incr(self.last);
        loop {
            // zero is an invalid id.
            if curr_id == 0 {
                curr_id = checked_incr(curr_id);
                continue;
            }

            if curr_id == self.last {
                return None;
            }

            if !self.registered(curr_id) {
                self.last = curr_id;
                return Some(curr_id);
            }
            curr_id = checked_incr(curr_id);
        }
    }

    #[cfg(feature = "bitpack")]
    pub fn flush(&mut self) {
        self.id_table = [0; u16::MAX as usize / 8 + 1];
    }

    #[cfg(not(feature = "bitpack"))]
    pub fn flush(&mut self) {
        self.id_table = [0; u16::MAX as usize + 1];
    }

    /// internal use for iterating through the Ids.
    pub fn registered(&self, idx: u16) -> bool {
        let target_byte: u16 = target_byte(idx);
        let target_bit = target_bit(idx);
        self.id_table[target_byte as usize].bitand(target_bit) == target_bit
    }

    /// registers an Id as taken.
    pub fn register(&mut self, idx: u16) {
        let target_byte: u16 = target_byte(idx);
        let target_bit = target_bit(idx);
        self.id_table[target_byte as usize].bitor_assign(target_bit);
    }
}

fn target_bit(_id: u16) -> u8 {
    #[cfg(feature = "bitpack")]
    return 0b1000_0000u16.shr(_id % 8) as u8;
    #[cfg(not(feature = "bitpack"))]
    return 1;
}

fn target_byte(_id: u16) -> u16 {
    #[cfg(feature = "bitpack")]
    return _id / 8;
    #[cfg(not(feature = "bitpack"))]
    return 1;
}

fn checked_incr(int: u16) -> u16 {
    match int.checked_add(2) {
        Some(idx) => idx,
        None => int % 2,
    }
}

/// Clients are allotted all even numbers to u16::MAX, while Brokers are allocated odd numbers.
#[derive(Clone, Copy, PartialEq)]
pub enum IdGenType {
    Client,
    Broker,
}

#[cfg(test)]
mod id_gen {
    use crate::id::IdGenType;

    use super::IdGenerator;

    #[test]
    fn basic() {
        let mut gen = IdGenerator::new(IdGenType::Broker);
        let id = gen.next_id();
        assert_eq!(id, Some(2));

        let mut gen = IdGenerator::new(IdGenType::Client);
        let id = gen.next_id();
        assert_eq!(id, Some(1));
    }
    #[test]
    fn filled_then_unset() {
        let mut gen = IdGenerator::new(IdGenType::Broker);
        for _ in 0..=u16::MAX / 2 {
            gen.next_id();
        }

        let next_id = gen.next_id();

        assert_eq!(None, next_id);
        for i in 0..=u16::MAX / 2 {
            if i % 2 == 0 {
                gen.free_id(i);
            }
        }

        let next_id = gen.next_id();

        assert_eq!(next_id, Some(2));

        let mut gen = IdGenerator::new(IdGenType::Client);
        for _ in 0..=u16::MAX / 2 {
            gen.next_id();
        }

        let next_id = gen.next_id();

        assert_eq!(None, next_id);
        for i in 0..=u16::MAX {
            if i % 2 == 1 {
                gen.free_id(i);
            }
        }

        let next_id = gen.next_id();

        assert_eq!(next_id, Some(1));
    }
}
