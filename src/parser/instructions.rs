use crate::parser::types::{CommonFields, SwapType};
use borsh::{BorshDeserialize, BorshSerialize};
use strum_macros::Display;

#[derive(Clone, Debug, PartialEq, Display)]
pub enum AMMIxns {
    CreateAMM(CreateAMMArgs),
    Swap(SwapArgs),
    SwapEvent(SwapEvent),
}

#[derive(Debug, PartialEq, Clone, BorshDeserialize, BorshSerialize, Default)]
pub struct SwapEvent {
    common: CommonFields,
    inputAmount: u64,
    outputAmount: u64,
    swapType: SwapType,
}

#[derive(BorshDeserialize, BorshSerialize, Clone, Debug, PartialEq, Default)]
pub struct CreateAMMArgs {
    twapInitialObservation: u128,
    twapMaxObservationChangePerUpdate: u128,
    twapStartDelaySlots: u64,
}

#[derive(BorshDeserialize, BorshSerialize, Clone, Debug, PartialEq, Default)]
pub struct SwapArgs {
    swapType: SwapType,
    inputAmount: u64,
    outputAmountMint: u64,
}

pub const CREATE_AMM_DISCRIMINATOR: u8 = 242;
pub const SWAP_DISCRIMINATOR: u8 = 248;
pub const SWAP_EVENT_DISCRIMINATOR: u8 = 228;

impl AMMIxns {
    pub fn deserialize(buf: &[u8]) -> std::io::Result<Self> {
        if buf.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "empty buffer",
            ));
        }

        let discm = buf[0];
        println!("DISCRIMINATOR: {}", discm);

        match discm {
            CREATE_AMM_DISCRIMINATOR => {
                let mut reader = &buf[1..];
                Ok(Self::CreateAMM(CreateAMMArgs::deserialize(&mut reader)?))
            }

            SWAP_DISCRIMINATOR => {
                let mut reader = &buf[1..];
                Ok(Self::Swap(SwapArgs::deserialize(&mut reader)?))
            }

            SWAP_EVENT_DISCRIMINATOR => {
                if buf.len() < 16 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "buffer too small for event discriminator",
                    ));
                }

                let event = SwapEvent::deserialize(&mut &buf[16..])?;
                println!("{:#?}", event);

                Ok(Self::SwapEvent(event))
            }

            _ => Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "unknown discriminator",
            )),
        }
    }
}
