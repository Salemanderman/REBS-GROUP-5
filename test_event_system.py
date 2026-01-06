"""
Unit Tests for Reactive and Event-Based Systems

Tests cover:
- Event class functionality
- EventBus publish/subscribe mechanisms
- EventEmitter behavior
- Observer pattern implementation
- ReactiveProperty behavior
"""

import unittest
from datetime import datetime
from event_system import (
    Event, EventBus, EventEmitter, Observer, Subject, ReactiveProperty
)


class TestEvent(unittest.TestCase):
    """Test the Event class."""
    
    def test_event_creation(self):
        """Test creating an event."""
        event = Event(type="test", data={"value": 42})
        self.assertEqual(event.type, "test")
        self.assertEqual(event.data["value"], 42)
        self.assertIsInstance(event.timestamp, datetime)
    
    def test_event_with_source(self):
        """Test event with source identifier."""
        event = Event(type="test", data=None, source="component_a")
        self.assertEqual(event.source, "component_a")


class TestEventBus(unittest.TestCase):
    """Test the EventBus class."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.event_bus = EventBus()
        self.received_events = []
    
    def test_subscribe_and_publish(self):
        """Test basic subscribe and publish."""
        def handler(event):
            self.received_events.append(event)
        
        self.event_bus.subscribe("test_event", handler)
        event = Event(type="test_event", data={"msg": "hello"})
        self.event_bus.publish(event)
        
        self.assertEqual(len(self.received_events), 1)
        self.assertEqual(self.received_events[0].data["msg"], "hello")
    
    def test_multiple_subscribers(self):
        """Test multiple subscribers to same event."""
        received_1 = []
        received_2 = []
        
        self.event_bus.subscribe("test", lambda e: received_1.append(e))
        self.event_bus.subscribe("test", lambda e: received_2.append(e))
        
        event = Event(type="test", data="data")
        self.event_bus.publish(event)
        
        self.assertEqual(len(received_1), 1)
        self.assertEqual(len(received_2), 1)
    
    def test_unsubscribe(self):
        """Test unsubscribing from events."""
        def handler(event):
            self.received_events.append(event)
        
        self.event_bus.subscribe("test", handler)
        result = self.event_bus.unsubscribe("test", handler)
        
        self.assertTrue(result)
        
        event = Event(type="test", data=None)
        self.event_bus.publish(event)
        
        self.assertEqual(len(self.received_events), 0)
    
    def test_event_history(self):
        """Test event history tracking."""
        event1 = Event(type="test", data=1)
        event2 = Event(type="test", data=2)
        
        self.event_bus.publish(event1)
        self.event_bus.publish(event2)
        
        history = self.event_bus.get_history()
        self.assertEqual(len(history), 2)
        self.assertEqual(history[0].data, 1)
        self.assertEqual(history[1].data, 2)
    
    def test_filtered_history(self):
        """Test filtering event history by type."""
        self.event_bus.publish(Event(type="type_a", data=1))
        self.event_bus.publish(Event(type="type_b", data=2))
        self.event_bus.publish(Event(type="type_a", data=3))
        
        history_a = self.event_bus.get_history("type_a")
        self.assertEqual(len(history_a), 2)
        self.assertEqual(history_a[0].data, 1)
        self.assertEqual(history_a[1].data, 3)
    
    def test_clear_subscribers(self):
        """Test clearing subscribers."""
        handler = lambda e: None
        self.event_bus.subscribe("test1", handler)
        self.event_bus.subscribe("test2", handler)
        
        self.event_bus.clear_subscribers("test1")
        
        # test1 should have no subscribers, test2 should still have one
        self.assertEqual(len(self.event_bus._subscribers.get("test1", [])), 0)
        self.assertEqual(len(self.event_bus._subscribers.get("test2", [])), 1)


class TestEventEmitter(unittest.TestCase):
    """Test the EventEmitter class."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.emitter = EventEmitter()
        self.received_data = []
    
    def test_on_and_emit(self):
        """Test registering listener and emitting events."""
        def handler(data):
            self.received_data.append(data)
        
        self.emitter.on("test", handler)
        self.emitter.emit("test", "hello")
        
        self.assertEqual(len(self.received_data), 1)
        self.assertEqual(self.received_data[0], "hello")
    
    def test_multiple_emissions(self):
        """Test multiple event emissions."""
        counter = {"count": 0}
        
        def handler(data):
            counter["count"] += 1
        
        self.emitter.on("increment", handler)
        self.emitter.emit("increment")
        self.emitter.emit("increment")
        self.emitter.emit("increment")
        
        self.assertEqual(counter["count"], 3)
    
    def test_off(self):
        """Test removing event listener."""
        def handler(data):
            self.received_data.append(data)
        
        self.emitter.on("test", handler)
        result = self.emitter.off("test", handler)
        
        self.assertTrue(result)
        
        self.emitter.emit("test", "data")
        self.assertEqual(len(self.received_data), 0)
    
    def test_once(self):
        """Test one-time event listener."""
        counter = {"count": 0}
        
        def handler(data):
            counter["count"] += 1
        
        self.emitter.once("test", handler)
        self.emitter.emit("test")
        self.emitter.emit("test")
        self.emitter.emit("test")
        
        # Handler should only be called once
        self.assertEqual(counter["count"], 1)


class TestObserverPattern(unittest.TestCase):
    """Test Observer pattern implementation."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.subject = Subject()
        self.updates_received = []
    
    def test_attach_and_notify(self):
        """Test attaching observer and receiving notifications."""
        class TestObserver(Observer):
            def __init__(self, test_case):
                self.test_case = test_case
            
            def update(self, subject, event_type, data):
                self.test_case.updates_received.append({
                    "event_type": event_type,
                    "data": data
                })
        
        observer = TestObserver(self)
        self.subject.attach(observer)
        self.subject.notify("test_event", {"value": 42})
        
        self.assertEqual(len(self.updates_received), 1)
        self.assertEqual(self.updates_received[0]["event_type"], "test_event")
        self.assertEqual(self.updates_received[0]["data"]["value"], 42)
    
    def test_multiple_observers(self):
        """Test multiple observers receiving notifications."""
        class CountingObserver(Observer):
            def __init__(self):
                self.count = 0
            
            def update(self, subject, event_type, data):
                self.count += 1
        
        obs1 = CountingObserver()
        obs2 = CountingObserver()
        obs3 = CountingObserver()
        
        self.subject.attach(obs1)
        self.subject.attach(obs2)
        self.subject.attach(obs3)
        
        self.subject.notify("test", None)
        
        self.assertEqual(obs1.count, 1)
        self.assertEqual(obs2.count, 1)
        self.assertEqual(obs3.count, 1)
    
    def test_detach(self):
        """Test detaching an observer."""
        class CountingObserver(Observer):
            def __init__(self):
                self.count = 0
            
            def update(self, subject, event_type, data):
                self.count += 1
        
        observer = CountingObserver()
        self.subject.attach(observer)
        self.subject.notify("test", None)
        
        result = self.subject.detach(observer)
        self.assertTrue(result)
        
        self.subject.notify("test", None)
        
        # Should only have received one notification
        self.assertEqual(observer.count, 1)


class TestReactiveProperty(unittest.TestCase):
    """Test ReactiveProperty class."""
    
    def test_initial_value(self):
        """Test creating property with initial value."""
        prop = ReactiveProperty(42)
        self.assertEqual(prop.value, 42)
    
    def test_value_change_notification(self):
        """Test that subscribers are notified of value changes."""
        prop = ReactiveProperty(0)
        notifications = []
        
        def handler(old_val, new_val):
            notifications.append((old_val, new_val))
        
        prop.subscribe(handler)
        prop.value = 10
        prop.value = 20
        
        self.assertEqual(len(notifications), 2)
        self.assertEqual(notifications[0], (0, 10))
        self.assertEqual(notifications[1], (10, 20))
    
    def test_no_notification_when_same_value(self):
        """Test that no notification occurs when value doesn't change."""
        prop = ReactiveProperty(5)
        notifications = []
        
        prop.subscribe(lambda o, n: notifications.append((o, n)))
        prop.value = 5  # Same value
        
        self.assertEqual(len(notifications), 0)
    
    def test_multiple_subscribers(self):
        """Test multiple subscribers to same property."""
        prop = ReactiveProperty(0)
        count1 = {"count": 0}
        count2 = {"count": 0}
        
        prop.subscribe(lambda o, n: count1.update({"count": count1["count"] + 1}))
        prop.subscribe(lambda o, n: count2.update({"count": count2["count"] + 1}))
        
        prop.value = 1
        prop.value = 2
        
        self.assertEqual(count1["count"], 2)
        self.assertEqual(count2["count"], 2)
    
    def test_unsubscribe(self):
        """Test unsubscribing from property changes."""
        prop = ReactiveProperty(0)
        notifications = []
        
        def handler(old_val, new_val):
            notifications.append((old_val, new_val))
        
        prop.subscribe(handler)
        prop.value = 1
        
        result = prop.unsubscribe(handler)
        self.assertTrue(result)
        
        prop.value = 2
        
        # Should only have one notification
        self.assertEqual(len(notifications), 1)


class TestThreadSafety(unittest.TestCase):
    """Test thread safety of components."""
    
    def test_eventbus_concurrent_publish(self):
        """Test EventBus with concurrent publishers."""
        import threading
        
        event_bus = EventBus()
        received = []
        
        def handler(event):
            received.append(event)
        
        event_bus.subscribe("test", handler)
        
        def publish_events():
            for i in range(10):
                event_bus.publish(Event(type="test", data=i))
        
        threads = [threading.Thread(target=publish_events) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        
        # Should have received 50 events (5 threads * 10 events)
        self.assertEqual(len(received), 50)


if __name__ == "__main__":
    unittest.main()
