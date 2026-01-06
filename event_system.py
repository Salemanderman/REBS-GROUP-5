"""
Reactive and Event-Based Systems Assignment 2
Core Event System Implementation

This module provides the foundational components for building reactive
and event-based systems, including:
- Event class for encapsulating event data
- EventBus for centralized event management
- EventEmitter for decentralized event emission
- Observer pattern implementation
"""

from typing import Callable, Dict, List, Any, Optional
from dataclasses import dataclass
from datetime import datetime
import threading
from abc import ABC, abstractmethod


@dataclass
class Event:
    """
    Represents an event in the system.
    
    Attributes:
        type: The type/name of the event
        data: The payload data associated with the event
        timestamp: When the event was created
        source: Optional identifier of the event source
    """
    type: str
    data: Any
    timestamp: datetime = None
    source: Optional[str] = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now()


class EventBus:
    """
    Centralized event bus for publish-subscribe pattern.
    
    The EventBus allows components to communicate through events without
    direct coupling. Publishers emit events to the bus, and subscribers
    receive events they're interested in.
    """
    
    def __init__(self):
        self._subscribers: Dict[str, List[Callable]] = {}
        self._lock = threading.Lock()
        self._event_history: List[Event] = []
        self._max_history = 100
    
    def subscribe(self, event_type: str, handler: Callable[[Event], None]) -> None:
        """
        Subscribe to events of a specific type.
        
        Args:
            event_type: The type of event to subscribe to
            handler: Callback function to handle the event
        """
        with self._lock:
            if event_type not in self._subscribers:
                self._subscribers[event_type] = []
            self._subscribers[event_type].append(handler)
    
    def unsubscribe(self, event_type: str, handler: Callable[[Event], None]) -> bool:
        """
        Unsubscribe from events of a specific type.
        
        Args:
            event_type: The type of event to unsubscribe from
            handler: The handler to remove
            
        Returns:
            True if handler was found and removed, False otherwise
        """
        with self._lock:
            if event_type in self._subscribers:
                try:
                    self._subscribers[event_type].remove(handler)
                    return True
                except ValueError:
                    return False
            return False
    
    def publish(self, event: Event) -> None:
        """
        Publish an event to all subscribers.
        
        Args:
            event: The event to publish
        """
        with self._lock:
            # Store in history
            self._event_history.append(event)
            if len(self._event_history) > self._max_history:
                self._event_history.pop(0)
            
            # Get subscribers for this event type
            handlers = self._subscribers.get(event.type, []).copy()
        
        # Call handlers outside the lock to prevent deadlocks
        for handler in handlers:
            try:
                handler(event)
            except Exception as e:
                print(f"Error in event handler for {event.type}: {e}")
    
    def get_history(self, event_type: Optional[str] = None) -> List[Event]:
        """
        Get event history, optionally filtered by type.
        
        Args:
            event_type: Optional filter for event type
            
        Returns:
            List of events from history
        """
        with self._lock:
            if event_type is None:
                return self._event_history.copy()
            return [e for e in self._event_history if e.type == event_type]
    
    def clear_subscribers(self, event_type: Optional[str] = None) -> None:
        """
        Clear all subscribers, optionally for a specific event type.
        
        Args:
            event_type: Optional event type to clear subscribers for
        """
        with self._lock:
            if event_type is None:
                self._subscribers.clear()
            elif event_type in self._subscribers:
                del self._subscribers[event_type]


class EventEmitter:
    """
    Decentralized event emitter following the Observer pattern.
    
    Each EventEmitter maintains its own set of listeners and can emit
    events independently. This is useful for component-specific events.
    """
    
    def __init__(self):
        self._listeners: Dict[str, List[Callable]] = {}
        self._lock = threading.Lock()
    
    def on(self, event_type: str, handler: Callable) -> None:
        """
        Register an event listener.
        
        Args:
            event_type: The type of event to listen for
            handler: Callback function to handle the event
        """
        with self._lock:
            if event_type not in self._listeners:
                self._listeners[event_type] = []
            self._listeners[event_type].append(handler)
    
    def off(self, event_type: str, handler: Callable) -> bool:
        """
        Remove an event listener.
        
        Args:
            event_type: The type of event to stop listening for
            handler: The handler to remove
            
        Returns:
            True if handler was removed, False otherwise
        """
        with self._lock:
            if event_type in self._listeners:
                try:
                    self._listeners[event_type].remove(handler)
                    return True
                except ValueError:
                    return False
            return False
    
    def emit(self, event_type: str, data: Any = None) -> None:
        """
        Emit an event to all registered listeners.
        
        Args:
            event_type: The type of event to emit
            data: Optional data to send with the event
        """
        with self._lock:
            handlers = self._listeners.get(event_type, []).copy()
        
        for handler in handlers:
            try:
                handler(data)
            except Exception as e:
                print(f"Error in listener for {event_type}: {e}")
    
    def once(self, event_type: str, handler: Callable) -> None:
        """
        Register a one-time event listener that auto-removes after first call.
        
        Args:
            event_type: The type of event to listen for
            handler: Callback function to handle the event
        """
        def wrapper(data):
            handler(data)
            self.off(event_type, wrapper)
        
        self.on(event_type, wrapper)


class Observer(ABC):
    """
    Abstract base class for observers in the Observer pattern.
    
    Observers watch subjects and react to their state changes.
    """
    
    @abstractmethod
    def update(self, subject: 'Subject', event_type: str, data: Any) -> None:
        """
        Called when the observed subject changes state.
        
        Args:
            subject: The subject that changed
            event_type: Type of change that occurred
            data: Additional data about the change
        """
        pass


class Subject:
    """
    Subject class for the Observer pattern.
    
    Maintains a list of observers and notifies them of state changes.
    """
    
    def __init__(self):
        self._observers: List[Observer] = []
        self._lock = threading.Lock()
    
    def attach(self, observer: Observer) -> None:
        """
        Attach an observer to this subject.
        
        Args:
            observer: The observer to attach
        """
        with self._lock:
            if observer not in self._observers:
                self._observers.append(observer)
    
    def detach(self, observer: Observer) -> bool:
        """
        Detach an observer from this subject.
        
        Args:
            observer: The observer to detach
            
        Returns:
            True if observer was detached, False otherwise
        """
        with self._lock:
            try:
                self._observers.remove(observer)
                return True
            except ValueError:
                return False
    
    def notify(self, event_type: str, data: Any = None) -> None:
        """
        Notify all observers of a state change.
        
        Args:
            event_type: Type of change that occurred
            data: Additional data about the change
        """
        with self._lock:
            observers = self._observers.copy()
        
        for observer in observers:
            try:
                observer.update(self, event_type, data)
            except Exception as e:
                print(f"Error notifying observer: {e}")


class ReactiveProperty:
    """
    A property that notifies observers when its value changes.
    
    This demonstrates reactive programming principles where changes
    automatically propagate to interested parties.
    """
    
    def __init__(self, initial_value: Any = None):
        self._value = initial_value
        self._subscribers: List[Callable[[Any, Any], None]] = []
        self._lock = threading.Lock()
    
    @property
    def value(self) -> Any:
        """Get the current value."""
        return self._value
    
    @value.setter
    def value(self, new_value: Any) -> None:
        """
        Set a new value and notify all subscribers.
        
        Args:
            new_value: The new value to set
        """
        old_value = self._value
        if old_value != new_value:
            self._value = new_value
            self._notify_change(old_value, new_value)
    
    def subscribe(self, callback: Callable[[Any, Any], None]) -> None:
        """
        Subscribe to value changes.
        
        Args:
            callback: Function to call when value changes.
                      Receives (old_value, new_value) as arguments.
        """
        with self._lock:
            self._subscribers.append(callback)
    
    def unsubscribe(self, callback: Callable[[Any, Any], None]) -> bool:
        """
        Unsubscribe from value changes.
        
        Args:
            callback: The callback to remove
            
        Returns:
            True if callback was removed, False otherwise
        """
        with self._lock:
            try:
                self._subscribers.remove(callback)
                return True
            except ValueError:
                return False
    
    def _notify_change(self, old_value: Any, new_value: Any) -> None:
        """Notify all subscribers of the value change."""
        with self._lock:
            callbacks = self._subscribers.copy()
        
        for callback in callbacks:
            try:
                callback(old_value, new_value)
            except Exception as e:
                print(f"Error in reactive property subscriber: {e}")
