use crate::datasources::redpanda::producer::ProducerMessage as ProduceMessage;
use crate::datasources::zenoh::arguments::Message as ZenohMessage;
use crate::index;
use crate::models::order::{Order, OrderStatusInternal};
use crate::models::rcrefcellorder::RcRefCellOrder;
use crate::prelude::*;
use crate::threads::kdb::KDBMessage;
use crate::usecases::orderbook::{OrderBook, OrderBookSide, OrderMap, Qty, SideBook};
use crate::utils::time::timestamp_nano;
use bitwyre_flatbuffers_rust::order_generated::bitwyre::flatbuffers::order::{
    ExecType, OrderEventType, OrderRejectReason, OrderStatus, OrderType, Side,
};
use ringbuf::traits::*;
use ringbuf::HeapProd;
use std::cell::RefCell;
use std::cell::RefMut;
use std::error::Error;
use std::ops::DerefMut;
use std::rc::Rc;

#[cfg(test)]
use ringbuf::HeapRb;

use crate::events::event_flatbuffer_builder::EventFlatBufferBuilder;
use crate::events::event_kdb::EventKDB;
use crate::utils::environment::ENVIRONMENT;
use bitwyre_flatbuffers_rust::cancel_order_generated::bitwyre::flatbuffers::cancel_order::CancelOrderType;
use bitwyre_flatbuffers_rust::orderbook_generated::bitwyre::flatbuffers::orderbook::OrderbookEventType;

#[cfg(test)]
use std::cell::Ref;

pub struct Matcher {
    book: Option<OrderBook>,
    produce_buff_prod: HeapProd<ProduceMessage>,
    kdb_buff_prod: HeapProd<KDBMessage>,
    zenoh_buff_prod: HeapProd<ZenohMessage>,
    pub(crate) sequence: u64,
    is_restoration: bool,
    pub event_kdb: EventKDB,
    pub event_fb: EventFlatBufferBuilder,
}

type MatchFunc = for<'a> fn(&'a mut Matcher, Order);
const FUNC_NUM: usize = (OrderType::ENUM_MAX) as usize * (Side::ENUM_MAX) as usize;

impl Matcher {
    #[inline]
    pub fn set_restoration(&mut self, is_restoration: bool) {
        self.is_restoration = is_restoration;
    }

    #[inline]
    pub fn push_produce_if_running(&mut self, mut message: ProduceMessage) {
        if self.is_restoration {
            return;
        }

        loop {
            let Err(_message_) = self.produce_buff_prod.try_push(message) else {
                break;
            };
            warn!("Producer Produce Queue is full!");
            message = _message_;
        }
    }

    #[inline]
    pub fn push_kdb_if_running(&mut self, mut message: KDBMessage) {
        if self.is_restoration {
            return;
        }

        loop {
            let Err(_message_) = self.kdb_buff_prod.try_push(message) else {
                break;
            };
            warn!("KDB Producer Queue is full!");
            message = _message_;
        }
    }

    #[inline]
    pub fn push_zenoh_if_running(&mut self, mut message: ZenohMessage) {
        if self.is_restoration {
            return;
        }

        loop {
            let Err(_message_) = self.zenoh_buff_prod.try_push(message) else {
                break;
            };
            warn!("Zenoh Producer Queue is full!");
            message = _message_;
        }
    }

    #[inline]
    pub fn new(
        produce_buff_prod: HeapProd<ProduceMessage>,
        kdb_buff_prod: HeapProd<KDBMessage>,
        zenoh_buff_prod: HeapProd<ZenohMessage>,
    ) -> Self {
        Self {
            book: Some(OrderBook::new_empty()),
            sequence: 0,
            produce_buff_prod,
            kdb_buff_prod,
            zenoh_buff_prod,
            is_restoration: false,
            event_kdb: EventKDB::new(),
            event_fb: EventFlatBufferBuilder::new(),
        }
    }

    #[cfg(test)]
    #[inline]
    pub fn new_empty() -> Self {
        let produce_buff = HeapRb::<ProduceMessage>::new(1000);
        let kdb_buff = HeapRb::<KDBMessage>::new(1000);
        let zenoh_buff = HeapRb::<ZenohMessage>::new(1000);

        let (produce_buff_prod, _) = produce_buff.split();
        let (kdb_buff_prod, _) = kdb_buff.split();
        let (zenoh_buff_prod, _) = zenoh_buff.split();

        Self {
            book: Some(OrderBook::new_empty()),
            sequence: 0,
            produce_buff_prod,
            kdb_buff_prod,
            zenoh_buff_prod,
            is_restoration: false,
            event_kdb: EventKDB::new(),
            event_fb: EventFlatBufferBuilder::new(),
        }
    }

    #[cfg(test)]
    #[inline]
    pub fn len_kdb_buff(&self) -> usize {
        self.kdb_buff_prod.occupied_len()
    }

    #[inline]
    pub fn get_book(&self) -> &OrderBook {
        self.book.as_ref().unwrap()
    }

    #[inline]
    pub fn set_book(&mut self, book: OrderBook) {
        self.book = Some(book);
    }

    const MATCH_FUNCTIONS: [MatchFunc; FUNC_NUM] = {
        let mut arr: [MatchFunc; FUNC_NUM] = [Matcher::unimplemented_match; FUNC_NUM];
        arr[index!(OrderType::LIMIT, Side::BUY)] = Matcher::match_limit_buy;
        arr[index!(OrderType::LIMIT, Side::SELL)] = Matcher::match_limit_sell;
        arr[index!(OrderType::MARKET, Side::BUY)] = Matcher::match_market_buy;
        arr[index!(OrderType::MARKET, Side::SELL)] = Matcher::match_market_sell;
        arr[index!(OrderType::POST_ONLY, Side::BUY)] = Matcher::match_post_only_buy;
        arr[index!(OrderType::POST_ONLY, Side::SELL)] = Matcher::match_post_only_sell;
        arr[index!(OrderType::IOC, Side::BUY)] = Matcher::match_ioc_buy;
        arr[index!(OrderType::IOC, Side::SELL)] = Matcher::match_ioc_sell;
        arr[index!(OrderType::FOK, Side::BUY)] = Matcher::match_fok_buy;
        arr[index!(OrderType::FOK, Side::SELL)] = Matcher::match_fok_sell;
        arr
    };

    #[inline]
    pub fn match_order(&mut self, order: Order) {
        let index = order.get_func_map_index();
        Self::MATCH_FUNCTIONS[index](self, order);
    }

    pub fn cancel_order(&mut self, order_uuid: &str, quantity: i64, reason: CancelOrderType) {
        let mut book = self.book.take().unwrap();

        self.delete_order(
            order_uuid,
            &mut book.order_map,
            &mut book.bids,
            &mut book.asks,
            quantity,
            reason,
        );

        let bids_snapshot = book.bids.generate_snapshot();
        let asks_snapshot = book.asks.generate_snapshot();
        self.send_order_book_event(ENVIRONMENT.asset_pair.clone(), bids_snapshot, asks_snapshot);
        self.book = Some(book);
    }

    #[inline]
    pub fn get_sequence(&self) -> u64 {
        self.sequence
    }

    #[inline]
    pub fn len(&self) -> usize {
        let book = self.book.as_ref().unwrap();
        book.order_map.len()
    }

    #[cfg(test)]
    #[inline]
    pub fn get_best_bid_order(&self) -> Result<Ref<Order>, Box<dyn Error>> {
        let book = self.book.as_ref().unwrap();
        if let Some(order) = book.bids.peek_first() {
            return Ok(order.0.borrow());
        }

        Err("Error. Bids sidebook is empty".into())
    }

    #[cfg(test)]
    #[inline]
    pub fn get_best_ask_order(&self) -> Result<Ref<Order>, Box<dyn Error>> {
        let book = self.book.as_ref().unwrap();
        if let Some(order) = book.asks.peek_first() {
            return Ok(order.0.borrow());
        }

        Err("Error. Sell sidebook is empty".into())
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        let book = self.book.as_ref().unwrap();
        book.asks.empty() && book.bids.empty()
    }

    #[inline]
    fn reject_order(&mut self, order: &mut Order, reject_reason: OrderRejectReason) {
        order.order_reject_reason = reject_reason;
        order.exec_type = ExecType::REJECTED;
        order.status = OrderStatus::REJECTED;

        self._send_event_order_to_kdb(order);
        self._send_enqueue_snapshot_order_event(order);
    }

    #[inline]
    fn add_order<S>(&mut self, order: Order, order_map: &mut OrderMap, sidebook: &mut SideBook<S>)
    where
        S: OrderBookSide,
    {
        if order_map.contains_key(&order.order_uuid) {
            warn!("Order already exists, not adding");
            return;
        }
        self.send_place_order_event(&order);
        let order_uuid = order.order_uuid.clone();

        let order_rc = RcRefCellOrder(Rc::new(RefCell::new(order)));

        sidebook.add_order(RcRefCellOrder::clone(&order_rc));

        order_map.insert(order_uuid, order_rc);
    }

    #[inline]
    pub(crate) fn place_order<S>(
        &mut self,
        mut order: Order,
        order_map: &mut OrderMap,
        sidebook: &mut SideBook<S>,
    ) where
        S: OrderBookSide,
    {
        if order.remaining == 0 {
            return;
        }

        self.sequence += 1;
        order.status = OrderStatus::ACCEPTED_FOR_BIDING;
        order.exec_type = ExecType::NEW;
        order.transact_time = timestamp_nano();
        order.sequence = self.sequence;

        // Add event factory calls here
        self.add_order(order, order_map, sidebook);
    }

    fn set_accepted_for_bidding(&mut self, order: &mut Order) {
        order.status = OrderStatus::ACCEPTED_FOR_BIDING;
        order.exec_type = ExecType::NEW;
        order.transact_time = timestamp_nano();
        order.sequence = self.sequence;
    }

    #[inline]
    fn send_place_order_event(&mut self, order: &Order) {
        self._send_event_order_to_kdb(order);
        self._send_enqueue_snapshot_order_event(order);
        self._send_event_order_book_to_kdb(
            OrderbookEventType::OB_ORDER_INSERTED,
            order,
            order.get_order_qty(),
        );
        self._send_enqueue_order_event(order, OrderEventType::INSERTED, 0, 0);
    }

    #[inline]
    fn cancel_remaining_order(&mut self, order: &mut Order) {
        order.exec_type = ExecType::CANCELLED;
        order.status = OrderStatus::CANCELLED;
        order.transact_time = timestamp_nano();

        info!(
            "Order is of type IOC or FOK, cancelling remaining qty.
            Order: {}
            Remaining: {}",
            order.order_uuid, order.remaining
        );

        // Enqueue IOC/FOK cancel order event here
        self.send_cancel_event(order, order.remaining, OrderEventType::PARTIAL_CANCEL);
    }

    #[inline]
    fn partial_cancel(
        &mut self,
        mut order: RefMut<Order>,
        _order_map: &mut OrderMap,
        reduce_quantity: Qty,
        reason: CancelOrderType,
    ) {
        // send partial cancel event
        self.send_partial_cancel_reason_event(&order, reduce_quantity, reason);

        let remaining = order.remaining - reduce_quantity;

        // If other engines break (such as fail to display orders) add this
        // order.status = if order.filled == 0 { OrderStatus::ACCEPTED_FOR_BIDING }
        //      else { OrderStatus::PARTIALLY_FILLED };
        // order.exec_type = if order.filled == 0 { ExecType::NEW }
        //      else { ExecType::Trade }
        order.remaining = remaining;
        order.last_qty = remaining;
        order.order_status_internal = OrderStatusInternal::PartiallyCancelled;

        // Queue event factor events here
        self.send_cancel_event(&order, reduce_quantity, OrderEventType::CANCELLED);
    }

    #[inline]
    fn full_cancel(
        &mut self,
        mut order: RefMut<Order>,
        order_map: &mut OrderMap,
        reduce_quantity: Qty,
        reason: CancelOrderType,
    ) {
        self.send_full_cancel_reason_event(&order, reduce_quantity, reason);

        let cancelled_qty = order.remaining;

        order.remaining = 0;
        order.exec_type = ExecType::CANCELLED;
        order.order_status_internal = OrderStatusInternal::Cancelled;
        order.status = OrderStatus::CANCELLED;
        order.last_qty = 0;

        // Queue event factor events here
        self.send_cancel_event(&order, cancelled_qty, OrderEventType::CANCELLED);

        order_map.remove(&order.order_uuid);
    }

    fn remove<S>(
        &mut self,
        mut order: RefMut<Order>,
        book: &mut SideBook<S>,
        order_map: &mut OrderMap,
        reduce_quantity: Qty,
        reason: CancelOrderType,
    ) where
        S: OrderBookSide,
    {
        self.sequence += 1;

        let index = (reduce_quantity >= order.remaining) as usize;
        let new_reason =
            if reduce_quantity > order.remaining && reason != CancelOrderType::PARTIAL_CANCEL {
                CancelOrderType::PARTIAL_CANCEL_TOO_BIG
            } else {
                reason
            };

        type CancelFunc =
            for<'a, 'b> fn(&'a mut Matcher, RefMut<Order>, &'b mut OrderMap, Qty, CancelOrderType);
        const CANCEL_FUNC: [CancelFunc; 2] = [Matcher::partial_cancel, Matcher::full_cancel];

        order.last_price = order.order_price;
        order.transact_time = timestamp_nano();
        order.sequence = self.sequence;

        let order_uuid = order.order_uuid.clone();
        let price_level = order.order_price;

        CANCEL_FUNC[index](self, order, order_map, reduce_quantity, new_reason);

        if index != 0 {
            book.delete_order(&order_uuid, price_level);
        }
    }

    fn delete_order<S1, S2>(
        &mut self,
        order_uuid: &str,
        order_map: &mut OrderMap,
        buybook: &mut SideBook<S1>,
        askbook: &mut SideBook<S2>,
        quantity: i64,
        reason: CancelOrderType,
    ) where
        S1: OrderBookSide,
        S2: OrderBookSide,
    {
        let Some(order) = order_map.get(order_uuid) else {
            warn!("Did not find order");
            return;
        };

        let reduced_quantity = if quantity < 0 {
            order.0.borrow().remaining
        } else {
            quantity as u64
        };

        let order = order.clone();
        let order_borrow = order.0.borrow_mut();
        let side = order_borrow.side;

        self.send_check_double_cancellation_event(&order_borrow);

        if side == Side::BUY {
            self.remove(order_borrow, buybook, order_map, reduced_quantity, reason);
        } else {
            self.remove(order_borrow, askbook, order_map, reduced_quantity, reason);
        };
    }

    fn guard_self_match(
        &mut self,
        _incoming_order: &mut Order,
        _potential_match: &Order,
        order_match: bool,
    ) -> Result<bool, Box<dyn Error>> {
        if !order_match {
            // order_match should be false here
            return Ok(false);
        }
        Ok(true)

        // if incoming_order.user_uuid != potential_match.user_uuid {
        //     // order_match should be true here
        //     return Ok(true);
        // }

        // incoming_order.order_reject_reason = OrderRejectReason::SELF_MATCH;
        // incoming_order.status = OrderStatus::REJECTED;
        // incoming_order.exec_type = ExecType::REJECTED;

        // // Enqueue event here
        // let message = self.event_fb.enqueue_asset_balance_cancel_success(
        //     OrderEventType::CANCELLED,
        //     incoming_order.remaining,
        //     incoming_order,
        // )?;
        // self.push_produce_if_running(message);
        // self._send_enqueue_snapshot_order_event(incoming_order);
        // Err("Self match guard triggered.".into())
    }

    fn can_match(
        &mut self,
        incoming_order: &mut Order,
        potential_match: &mut Order,
    ) -> Result<bool, Box<dyn Error>> {
        if incoming_order.side == potential_match.side {
            self.reject_order(incoming_order, OrderRejectReason::MALICIUS);
            return Err("Order sides are the same. Unable to match.".into());
        }

        const COMP_LOGIC: [fn(&Order, &Order) -> bool; 2] = [
            |incoming_order, potential_match| {
                incoming_order.order_price >= potential_match.order_price
            },
            |incoming_order, potential_match| {
                incoming_order.order_price <= potential_match.order_price
            },
        ];

        let order_match =
            COMP_LOGIC[incoming_order.side.0 as usize - 1](incoming_order, potential_match);
        self.guard_self_match(incoming_order, potential_match, order_match)
    }

    fn consume_match(
        &mut self,
        incoming_order: &mut Order,
        matched_order: &mut Order,
        order_map: &mut OrderMap,
    ) {
        let bigger: bool = incoming_order.remaining > matched_order.remaining;
        let smaller: bool = incoming_order.remaining < matched_order.remaining;
        // explanation:
        //     if negative then bigger = 0 and smaller = 1 so index = 0
        //     if the same then bigger = 0 and smaller = 0 so index = 1
        //     if positive then bigger = 1 and smaller = 0 so index = 2
        // note:
        // there's the spaceship operator in c++ <=> (props to sam xD)
        // unfortunately, there's no rust equivalent :((((
        let index = 1_usize + (bigger as usize) - (smaller as usize);

        type ConsumeFunc =
            for<'a, 'b, 'c, 'd> fn(&'a mut Matcher, &'b mut Order, &'c mut Order, &'d mut OrderMap);
        const CONSUME_LOGIC: [ConsumeFunc; 3] = [
            Matcher::consume_match_smaller,
            Matcher::consume_match_equal,
            Matcher::consume_match_bigger,
        ];

        incoming_order.transact_time = timestamp_nano();
        matched_order.transact_time = timestamp_nano();
        incoming_order.exec_type = ExecType::TRADE;
        matched_order.exec_type = ExecType::TRADE;
        self.sequence += 1;

        CONSUME_LOGIC[index](self, incoming_order, matched_order, order_map);
    }

    // When incoming order is greater than matched order
    #[inline]
    fn consume_match_bigger(
        &mut self,
        incoming_order: &mut Order,
        matched_order: &mut Order,
        order_map: &mut OrderMap,
    ) {
        let filled_quantity = matched_order.remaining;
        let filled_price = matched_order.order_price;

        incoming_order.set_order_partially_filled(
            matched_order.order_uuid.clone(),
            filled_price,
            filled_quantity,
            self.sequence,
        );

        matched_order.set_order_filled(
            incoming_order.order_uuid.clone(),
            filled_price,
            filled_quantity,
            self.sequence,
        );

        let trade_balance = incoming_order.trade_balance(matched_order, filled_quantity);

        self.send_trade_event(
            trade_balance,
            incoming_order,
            OrderbookEventType::OB_NONE,
            OrderEventType::PARTIALLY_FILLED,
            matched_order,
            OrderbookEventType::OB_ORDER_FILLED,
            OrderEventType::FULLY_FILLED,
        );

        order_map.remove(&matched_order.order_uuid);
    }

    // When matched order is greater than incoming order
    #[inline]
    fn consume_match_smaller(
        &mut self,
        incoming_order: &mut Order,
        matched_order: &mut Order,
        _order_map: &mut OrderMap,
    ) {
        let filled_quantity = incoming_order.remaining;
        let filled_price = matched_order.order_price;

        incoming_order.set_order_filled(
            matched_order.order_uuid.clone(),
            filled_price,
            filled_quantity,
            self.sequence,
        );

        matched_order.set_order_partially_filled(
            incoming_order.order_uuid.clone(),
            filled_price,
            filled_quantity,
            self.sequence,
        );

        let trade_balance = incoming_order.trade_balance(matched_order, filled_quantity);

        self.send_trade_event(
            trade_balance,
            incoming_order,
            OrderbookEventType::OB_NONE,
            OrderEventType::FULLY_FILLED,
            matched_order,
            OrderbookEventType::OB_ORDER_PARTIALLY_FILLED,
            OrderEventType::PARTIALLY_FILLED,
        );
    }

    // When matched order is equal to the incoming order
    #[inline]
    fn consume_match_equal(
        &mut self,
        incoming_order: &mut Order,
        matched_order: &mut Order,
        order_map: &mut OrderMap,
    ) {
        let filled_quantity = matched_order.remaining;
        let filled_price = matched_order.order_price;

        incoming_order.set_order_filled(
            matched_order.order_uuid.clone(),
            filled_price,
            filled_quantity,
            self.sequence,
        );

        matched_order.set_order_filled(
            incoming_order.order_uuid.clone(),
            filled_price,
            filled_quantity,
            self.sequence,
        );

        let trade_balance = incoming_order.trade_balance(matched_order, filled_quantity);

        self.send_trade_event(
            trade_balance,
            incoming_order,
            OrderbookEventType::OB_NONE,
            OrderEventType::FULLY_FILLED,
            matched_order,
            OrderbookEventType::OB_ORDER_FILLED,
            OrderEventType::FULLY_FILLED,
        );

        order_map.remove(&matched_order.order_uuid);
    }

    // If it matches exactly -> Needs to iterate consumed orders + 1 (+1 to delete the order)
    fn count_fok_matches<S>(&mut self, order: &mut Order, match_sbook: &mut SideBook<S>) -> usize
    where
        S: OrderBookSide,
    {
        let mut order_remaining = order.remaining as i128;
        let iter = match_sbook.iter();
        let mut counter: usize = 0;

        for RcRefCellOrder(rc_order) in iter {
            let Ok(mut matched_order) = rc_order.try_borrow_mut() else {
                error!("The matched order is mutably borrowed");
                break;
            };
            let matched_order = matched_order.deref_mut();
            if order_remaining <= 0 {
                return counter + (order_remaining == 0) as usize;
            }

            match self.can_match(order, matched_order) {
                Ok(true) => {
                    order_remaining -= matched_order.remaining as i128;
                    counter += 1;
                }

                Ok(false) => return 0,

                Err(e) => {
                    error!(
                        "Error matching order: {}.
                        order: {},
                        user: {}",
                        e, order.order_uuid, order.user_uuid
                    );

                    return 0;
                }
            }
        }

        if order_remaining <= 0 {
            return counter + (order_remaining == 0) as usize;
        }

        0
    }

    fn match_limit<S1, S2>(
        &mut self,
        mut order: Order,
        order_sbook: &mut SideBook<S1>,
        match_sbook: &mut SideBook<S2>,
        order_map: &mut OrderMap,
    ) where
        S1: OrderBookSide,
        S2: OrderBookSide,
    {
        let pop_iter = match_sbook.pop_best_iter();

        for RcRefCellOrder(rc_order) in pop_iter {
            let Ok(mut match_order) = rc_order.try_borrow_mut() else {
                error!("The matched order is mutably borrowed");
                break;
            };
            let match_order = match_order.deref_mut();

            if order.remaining == 0 {
                break;
            }

            match self.can_match(&mut order, match_order) {
                Ok(true) => self.consume_match(&mut order, match_order, order_map),
                Ok(false) => {
                    self.set_accepted_for_bidding(&mut order);
                    self.add_order(order, order_map, order_sbook);
                    match_sbook.remove_empty_price_levels();
                    return;
                }

                Err(e) => {
                    error!(
                        "Error matching order: {}.
                        order: {},
                        user: {}",
                        e, order.order_uuid, order.user_uuid
                    );

                    match_sbook.remove_empty_price_levels();
                    return;
                }
            }
        }
        match_sbook.remove_empty_price_levels();

        // Will only reach here when match_sbook has been completely consumed
        // or when the orderbook is empty (the while loop gets skipped)
        self.place_order(order, order_map, order_sbook);
    }

    fn match_market<S1, S2>(
        &mut self,
        mut order: Order,
        order_sbook: &mut SideBook<S1>,
        match_sbook: &mut SideBook<S2>,
        order_map: &mut OrderMap,
    ) where
        S1: OrderBookSide,
        S2: OrderBookSide,
    {
        let pop_iter = match_sbook.pop_best_iter();

        for RcRefCellOrder(rc_order) in pop_iter {
            let Ok(mut match_order) = rc_order.try_borrow_mut() else {
                error!("The matched order is mutably borrowed");
                break;
            };
            let match_order = match_order.deref_mut();

            if order.remaining == 0 {
                break;
            }

            order.order_price = match_order.order_price;

            match self.can_match(&mut order, match_order) {
                Ok(true) => self.consume_match(&mut order, match_order, order_map),
                Ok(false) => {
                    self.set_accepted_for_bidding(&mut order);
                    self.add_order(order, order_map, order_sbook);
                    match_sbook.remove_empty_price_levels();
                    return;
                }

                Err(e) => {
                    error!(
                        "Error matching order: {}.
                        order: {},
                        user: {}",
                        e, order.order_uuid, order.user_uuid
                    );

                    match_sbook.remove_empty_price_levels();
                    return;
                }
            }
        }
        match_sbook.remove_empty_price_levels();

        // Will only reach here when match_sbook has been completely consumed
        self.place_order(order, order_map, order_sbook);
    }

    fn match_post_only<S1, S2>(
        &mut self,
        mut order: Order,
        order_sbook: &mut SideBook<S1>,
        match_sbook: &mut SideBook<S2>,
        order_map: &mut OrderMap,
    ) where
        S1: OrderBookSide,
        S2: OrderBookSide,
    {
        let mut pop_iter = match_sbook.pop_best_iter();

        let Some(RcRefCellOrder(rc_order)) = pop_iter.next() else {
            self.place_order(order, order_map, order_sbook);
            match_sbook.remove_empty_price_levels();
            return;
        };

        let Ok(mut match_order) = rc_order.try_borrow_mut() else {
            error!("The matched order is mutably borrowed");
            match_sbook.remove_empty_price_levels();
            return;
        };

        let match_order = match_order.deref_mut();
        match self.can_match(&mut order, match_order) {
            Ok(true) => self.reject_order(&mut order, OrderRejectReason::MALICIUS),
            Ok(false) => self.place_order(order, order_map, order_sbook),

            Err(e) => {
                error!(
                    "Error matching order: {}
                order: {},
                user: {}",
                    e, order.order_uuid, order.user_uuid
                );
            }
        };
        match_sbook.remove_empty_price_levels();
    }

    fn match_ioc<S>(
        &mut self,
        mut order: Order,
        match_sbook: &mut SideBook<S>,
        order_map: &mut OrderMap,
    ) where
        S: OrderBookSide,
    {
        let Some((price_level, _)) = &match_sbook.get_best_price_level() else {
            self.reject_order(&mut order, OrderRejectReason::MALICIUS);
            error!(
                "Error, ioc order cannot be matched on empty orderbook
                id: {}",
                order.order_uuid
            );
            return;
        };

        order.order_price = S::px_key_to_px(**price_level);

        let pop_iter = match_sbook.pop_best_iter();

        for RcRefCellOrder(rc_order) in pop_iter {
            let Ok(mut match_order) = rc_order.try_borrow_mut() else {
                error!("The matched order is mutably borrowed");
                break;
            };
            let match_order = match_order.deref_mut();

            if order.remaining == 0 {
                break;
            }

            match self.can_match(&mut order, match_order) {
                Ok(true) => self.consume_match(&mut order, match_order, order_map),
                Ok(false) => {
                    // This happens when the matched order moves price levels
                    self.cancel_remaining_order(&mut order);
                    match_sbook.remove_empty_price_levels();
                    return;
                }

                Err(e) => {
                    error!(
                        "Error matching order: {}.
                        order: {},
                        user: {}",
                        e, order.order_uuid, order.user_uuid
                    );

                    match_sbook.remove_empty_price_levels();
                    return;
                }
            }
        }
        match_sbook.remove_empty_price_levels();

        // Will only reach here when match_sbook has been completely consumed
        // Cancel the remaining ioc order
        self.cancel_remaining_order(&mut order);
    }

    fn match_fok<S>(
        &mut self,
        mut order: Order,
        match_sbook: &mut SideBook<S>,
        order_map: &mut OrderMap,
    ) where
        S: OrderBookSide,
    {
        let pos = self.count_fok_matches(&mut order, match_sbook);

        if pos == 0 {
            self.reject_order(&mut order, OrderRejectReason::INCORRECT_QUANTITY);
            return;
        }

        let pop_best_iter = match_sbook.pop_best_iter().take(pos);

        for RcRefCellOrder(rc_order) in pop_best_iter {
            let Ok(mut match_order) = rc_order.try_borrow_mut() else {
                error!("The matched order is mutably borrowed");
                break;
            };
            let match_order = match_order.deref_mut();
            if order.remaining == 0 {
                break;
            }

            self.consume_match(&mut order, match_order, order_map);
        }

        match_sbook.remove_empty_price_levels();
    }

    fn match_limit_buy(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_limit(order, &mut book.bids, &mut book.asks, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_limit_sell(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_limit(order, &mut book.asks, &mut book.bids, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_market_buy(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_market_buy_aux(order, &mut book.bids, &mut book.asks, &mut book.order_map);
        // self.match_market(order, &mut book.bids, &mut book.asks, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_market_sell(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_market(order, &mut book.asks, &mut book.bids, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_post_only_buy(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_post_only(order, &mut book.bids, &mut book.asks, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_post_only_sell(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_post_only(order, &mut book.asks, &mut book.bids, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_ioc_buy(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_ioc(order, &mut book.asks, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_ioc_sell(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_ioc(order, &mut book.bids, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_fok_buy(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_fok(order, &mut book.asks, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn match_fok_sell(&mut self, order: Order) {
        let mut book = self.book.take().unwrap();
        let symbol = order.symbol.clone();
        self.match_fok(order, &mut book.bids, &mut book.order_map);
        self.send_order_book_event(
            symbol,
            book.bids.generate_snapshot(),
            book.asks.generate_snapshot(),
        );
        self.book = Some(book);
    }

    fn unimplemented_match(&mut self, _order: Order) {
        error!("Matching for this order type is unimplemented");
        error!("Order type is: {:?}", _order.order_type.0);
    }
}

unsafe impl Send for Matcher {}
unsafe impl Sync for Matcher {}
