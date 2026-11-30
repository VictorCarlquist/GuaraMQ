//! Protocol adapters. Each adapter translates wire frames into
//! `CoreCommand` (and replies back); the core never imports protocol
//! types.
//!
//! - `amqp091`: AMQP 0-9-1 (Pika, amqplib, lapin) — v0.1.
//! - `amqp10`: AMQP 1.0 — Phase 2.

pub mod amqp091;
pub mod amqp10;
