use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

#[derive(Serialize, Deserialize, BorshSerialize, BorshDeserialize, Clone, Debug, PartialEq)]
pub enum SwapType {
    Buy,
    Sell,
}

impl Default for SwapType {
    fn default() -> Self {
        Self::Buy
    }
}

#[derive(Serialize, Deserialize, BorshSerialize, BorshDeserialize, Clone, Debug, PartialEq, Default)]
pub struct CommonFields {
    pub slot: u64,
    unixTimestamp: i64,
    user: Pubkey,
    amm: Pubkey,
    postBaseReserves: u64,
    postQuoteReserves: u64,
    oracleLastPrice: u128,
    oracleLastObservation: u128,
    oracleAggregator: u128,
    seqNum: u64,
}
