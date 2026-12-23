# require python3
# -*- coding: utf-8 -*-

"""
Errors in handlers, wrong data, long silences of the broker: the core must keep working
"""

import threading
import time
import unittest

from automato.core import mqtt, system, utils
from automato.core import scripting_js

from helpers import CoreTestCase, receive

# Functions of the module, before FakeBroker replaces them
mqtt_publish = mqtt.publish

LIGHT = { 'light@lab': {
  'publish': { 'home/light': { 'type': 'object', 'events': { 'output': "js:({ value: payload['state'] })" } } },
  'subscribe': { 'home/light/set': { 'response': [ 'home/light' ], 'actions': { 'output-set': { 'qos': 1 } } } },
} }

class CommunicationThreadTest(CoreTestCase):
  def wait(self, check):
    end = time.time() + 3
    while not check() and time.time() < end:
      time.sleep(.01)
    return check()

  def test_delay_after_a_long_silence(self):
    now = system.timems()
    for minutes in [2, 17, 20, 59, 61, 60 * 24 * 365]:
      mqtt.mqtt_communication_recent_delay = 5000
      mqtt.mqtt_communication_recent_delay_timems = now
      mqtt._mqtt_communication_delay_update(3, now + minutes * 60000)
      self.assertEqual(mqtt.queueDelay(), 3)
    # Not decreased in the first minute
    mqtt._mqtt_communication_delay_update(4000, now)
    mqtt._mqtt_communication_delay_update(3, now + 30000)
    self.assertEqual(mqtt.queueDelay(), 4000)

  def test_thread_survives_errors(self):
    thread = mqtt.mqtt_communication_thread
    mqtt.mqtt_communication_queue.put({'type': 'subscribe'}) # Invalid: it has no "timems"
    received = []
    mqtt.config({'subscribe': {'[all]': lambda topic, *args: received.append(topic)}})
    mqtt.mqtt_communication_queue.put({'type': 'subscribe', 'topic': 'a/b', 'payload': b'1', 'qos': 0, 'retain': False, 'timems': system.timems()})
    self.assertTrue(self.wait(lambda: received == ['a/b']))
    self.assertTrue(thread.is_alive())

  def test_init_after_destroy(self):
    old = mqtt.mqtt_communication_thread
    mqtt.destroy()
    old.join(3)
    self.assertFalse(old.is_alive())
    mqtt.init()
    received = []
    mqtt.config({'subscribe': {'[all]': lambda topic, *args: received.append(topic)}})
    mqtt.mqtt_communication_queue.put({'type': 'subscribe', 'topic': 'a/b', 'payload': b'1', 'qos': 0, 'retain': False, 'timems': system.timems()})
    self.assertTrue(self.wait(lambda: received == ['a/b']))

  def test_invalid_payload_is_not_published(self):
    mqtt.config({'publish_before_connection_policy': 'queue'})
    mqtt.disconnect_queue.clear()
    mqtt_publish('a/b', {'v': set([1])}, 0, True)
    self.assertEqual(mqtt.disconnect_queue, [])
    mqtt_publish('a/b', {'v': 1}, 0, True)
    self.assertEqual(len(mqtt.disconnect_queue), 1)
    mqtt.disconnect_queue.clear()

class JsonExportTest(CoreTestCase):
  def test_not_finite_values(self):
    v = {'a': float('inf'), 'b': [float('-inf'), 1.5, (float('nan'), 'x')]}
    self.assertEqual(utils.json_import(utils.json_export(v)), {'a': None, 'b': [None, 1.5, [None, 'x']]})
    self.assertEqual(v['a'], float('inf')) # The original is not changed

  def test_not_serializable(self):
    self.assertIsNone(utils.json_export({'a': set([1])}))

class IsolationTest(CoreTestCase):
  definitions = LIGHT

  def test_errors_do_not_stop_other_handlers(self):
    calls = []
    def fail(*args):
      calls.append('fail')
      raise Exception('test')
    system.on_message(fail)
    system.on_message(lambda message: calls.append('message'))
    system.on_event('light@lab.output', fail)
    system.on_event('light@lab.output', lambda *args: calls.append('event'))
    receive('home/light', {'state': 1})
    self.assertEqual(calls.count('fail'), 2)
    self.assertEqual(calls.count('message'), 1)
    self.assertEqual(calls.count('event'), 1)

  def test_action_without_payload(self):
    self.entry('light@lab').do('output-set', {'value': 1})
    self.assertEqual([p['topic'] for p in self.broker.published], ['home/light/set'])

  def test_response_id_can_be_used_again(self):
    calls = []
    for i in range(2):
      self.assertTrue(system.subscribe_response(self.entry('light@lab'), system.Message('home/light/set', {}), callback = lambda *args: calls.append(i), id = 'x'))
      receive('home/light', {'state': i})
      system._subscription_timer_step()
    self.assertEqual(calls, [0, 1])

class TopicCacheTest(CoreTestCase):
  definitions = { 'dev@lab': { 'publish': { 'dev/x[js:payload["a"] == 1]': { 'type': 'object' } } } }

  def test_search_without_payload_does_not_change_the_others(self):
    system.entries_publishers_of('dev/x')
    self.assertEqual(list(system.entries_publishers_of('dev/x', {'a': 2})), [])
    self.assertEqual(len(system.entries_publishers_of('dev/x', {'a': 1})), 1)
    self.assertEqual(len(system.entries_publishers_of('dev/x')), 1)

class EventTimeTest(CoreTestCase):
  def test_order(self):
    times = [-1, -100, -200, 0, 100, 200]
    self.assertEqual(sorted([0, 200, -200, -1, 100, -100], key = system._event_time_order), times)

class EventsGroupsUnloadTest(CoreTestCase):
  def test_groups_of_unloaded_entry_are_removed(self):
    system.events_groups['light@lab.output'] = {}
    system.events_groups['other@lab.output'] = {}
    self.load(LIGHT)
    system.entry_unload('light@lab')
    self.assertEqual(list(system.events_groups), ['other@lab.output'])
    system.events_groups.clear()

class ScriptingCacheTest(unittest.TestCase):
  def test_same_code_used_in_different_ways(self):
    # The compiled code is cached by its text, but an expression and a function body are compiled in different ways
    for i in range(2):
      self.assertEqual(scripting_js.script_eval('jsf:return a + 1', {'a': 2}, cache = True), 3)
      self.assertEqual(scripting_js.script_eval('js:a + 1', {'a': 2}, cache = True), 3)
      self.assertIsNone(scripting_js.script_eval('jsf:a + 1', {'a': 2}, cache = True))

  def test_comment_at_the_end_of_a_function(self):
    self.assertEqual(scripting_js.script_eval('jsf:return a + 1 // comment', {'a': 2}, cache = True), 3)

if __name__ == '__main__':
  unittest.main()
