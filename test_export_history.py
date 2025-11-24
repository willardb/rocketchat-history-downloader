"""Unit tests for export-history.py

pipenv run pytest test_export_history.py -v

"""
import unittest
from unittest.mock import Mock, MagicMock, patch, mock_open
import datetime
import json
from export_history import (
    get_rocketchat_timestamp,
    Config,
    StateManager,
    RocketChatExporter,
    RateLimitError,
    ExportError,
    NULL_DATE,
    DATE_FORMAT
)


class TestGetRocketChatTimestamp(unittest.TestCase):
    """Test timestamp conversion"""
    
    def test_timestamp_format(self):
        """Test that timestamp is formatted correctly"""
        test_date = datetime.datetime(2024, 1, 15, 10, 30, 45, 123456)
        result = get_rocketchat_timestamp(test_date)
        self.assertEqual(result, "2024-01-15T10:30:45.123Z")
    
    def test_midnight(self):
        """Test midnight timestamp"""
        test_date = datetime.datetime(2024, 1, 1, 0, 0, 0, 0)
        result = get_rocketchat_timestamp(test_date)
        self.assertEqual(result, "2024-01-01T00:00:00.000Z")


class TestConfig(unittest.TestCase):
    """Test Config class"""
    
    @patch('configparser.ConfigParser')
    def test_config_properties(self, mock_configparser):
        """Test that config properties return correct values"""
        mock_config = MagicMock()
        mock_config.__getitem__.side_effect = lambda key: {
            'rc-api': {
                'pause_seconds': '2',
                'max_msg_count_per_day': '10000',
                'user_id': 'test_user',
                'auth_token': 'test_token',
                'server': 'https://test.rocket.chat'
            },
            'files': {
                'history_output_dir': './output/',
                'history_statefile': 'state.pkl'
            }
        }[key]
        
        mock_configparser.return_value = mock_config
        
        config = Config('test.cfg')
        config.config = mock_config
        mock_config.get = Mock(side_effect=lambda section, key, fallback=None: {
            ('rc-api', 'user_id'): 'test_user',
            ('rc-api', 'auth_token'): 'test_token',
            ('rc-api', 'user'): None,
            ('rc-api', 'pass'): None,
            ('logging', 'level'): 'INFO'
        }.get((section, key), fallback))
        
        self.assertEqual(config.polite_pause, 2)
        self.assertEqual(config.count_max, 10000)
        self.assertEqual(config.user_id, 'test_user')
        self.assertEqual(config.auth_token, 'test_token')
        self.assertEqual(config.server, 'https://test.rocket.chat')
        self.assertEqual(config.output_dir, './output/')
        self.assertEqual(config.state_file, './output/state.pkl')
        self.assertTrue(config.has_token_auth())
        self.assertFalse(config.has_password_auth())
    
    @patch('configparser.ConfigParser')
    def test_config_password_auth(self, mock_configparser):
        """Test password authentication configuration"""
        mock_config = MagicMock()
        mock_config.__getitem__.side_effect = lambda key: {
            'rc-api': {
                'pause_seconds': '2',
                'server': 'https://test.rocket.chat'
            }
        }[key]
        mock_config.get = Mock(side_effect=lambda section, key, fallback=None: {
            ('rc-api', 'user_id'): None,
            ('rc-api', 'auth_token'): None,
            ('rc-api', 'user'): 'testuser',
            ('rc-api', 'pass'): 'testpass',
            ('logging', 'level'): 'INFO'
        }.get((section, key), fallback))
        
        mock_configparser.return_value = mock_config
        config = Config('test.cfg')
        config.config = mock_config
        
        self.assertFalse(config.has_token_auth())
        self.assertTrue(config.has_password_auth())
        self.assertEqual(config.username, 'testuser')
        self.assertEqual(config.password, 'testpass')


class TestStateManager(unittest.TestCase):
    """Test StateManager class"""
    
    def setUp(self):
        """Set up test fixtures"""
        self.logger = Mock()
        self.state_manager = StateManager('test_state.pkl', self.logger)
    
    @patch('os.path.isfile', return_value=False)
    def test_load_creates_new_state(self, mock_isfile):
        """Test that load creates new state when file doesn't exist"""
        state = self.state_manager.load()
        self.assertIn('_meta', state)
        self.assertEqual(state['_meta']['schema_version'], 1.1)
    
    @patch('os.path.getsize', return_value=100)
    @patch('os.path.isfile', return_value=True)
    @patch('builtins.open', new_callable=mock_open)
    @patch('pickle.load')
    def test_load_existing_state(self, mock_pickle_load, mock_file, mock_isfile, mock_getsize):
        """Test loading existing state"""
        existing_state = {
            '_meta': {'schema_version': 1.1},
            'room1': {'name': 'test', 'type': 'channels'}
        }
        mock_pickle_load.return_value = existing_state
        
        state = self.state_manager.load()
        self.assertEqual(state, existing_state)
    
    def test_assemble_state_new_channel(self):
        """Test assembling state for a new channel"""
        self.state_manager.room_state = {}
        
        room_json = {
            'channels': [{
                '_id': 'ch1',
                'name': 'general',
                'ts': '2024-01-01T00:00:00.000Z',
                'lm': '2024-01-15T10:30:00.000Z'
            }]
        }
        
        self.state_manager.assemble_state(room_json, 'channels')
        
        self.assertIn('ch1', self.state_manager.room_state)
        self.assertEqual(self.state_manager.room_state['ch1']['name'], 'general')
        self.assertEqual(self.state_manager.room_state['ch1']['type'], 'channels')
    
    def test_assemble_state_direct_message(self):
        """Test assembling state for DM without name"""
        self.state_manager.room_state = {}
        
        room_json = {
            'ims': [{
                '_id': 'dm1',
                'ts': '2024-01-01T00:00:00.000Z'
            }]
        }
        
        self.state_manager.assemble_state(room_json, 'ims')
        
        self.assertIn('dm1', self.state_manager.room_state)
        self.assertEqual(self.state_manager.room_state['dm1']['name'], 'direct-dm1')
    
    @patch('os.path.getsize', return_value=100)
    @patch('builtins.open', new_callable=mock_open)
    @patch('pickle.dump')
    def test_save_state(self, mock_pickle_dump, mock_file, mock_getsize):
        """Test saving state"""
        self.state_manager.room_state = {'test': 'data'}
        self.state_manager.save()
        
        mock_pickle_dump.assert_called_once()
    
    def test_save_readonly(self):
        """Test that save skips writing in readonly mode"""
        # Create a readonly state manager
        readonly_manager = StateManager('test_state.pkl', self.logger, readonly=True)
        readonly_manager.room_state = {'test': 'data'}
        
        with patch('builtins.open', new_callable=mock_open) as mock_file:
            readonly_manager.save()
            mock_file.assert_not_called()


class TestRocketChatExporter(unittest.TestCase):
    """Test RocketChatExporter class"""
    
    def setUp(self):
        """Set up test fixtures"""
        self.config = Mock()
        self.config.user_id = 'test_user'
        self.config.auth_token = 'test_token'
        self.config.server = 'https://test.rocket.chat'
        self.config.polite_pause = 1
        self.config.count_max = 1000
        self.config.output_dir = './output/'
        
        self.logger = Mock()
        self.exporter = RocketChatExporter(self.config, self.logger)
        
    def test_state_manager_assignment(self):
        """Test that state_manager can be assigned to exporter"""
        state_manager = Mock()
        self.exporter.state_manager = state_manager
        self.assertEqual(self.exporter.state_manager, state_manager)
    
    @patch('export_history.RocketChat')
    @patch('export_history.sleep')
    def test_connect(self, mock_sleep, mock_rocketchat):
        """Test connecting to RocketChat with token auth"""
        mock_rocket_instance = Mock()
        mock_me_response = Mock()
        mock_me_response.status_code = 200
        mock_rocket_instance.me.return_value = mock_me_response
        mock_rocketchat.return_value = mock_rocket_instance
        
        self.exporter.connect()
        
        mock_rocketchat.assert_called_once_with(
            user_id='test_user',
            auth_token='test_token',
            server_url='https://test.rocket.chat'
        )
        self.assertEqual(self.exporter.rocket, mock_rocket_instance)
    
    @patch('export_history.RocketChat')
    @patch('export_history.sleep')
    def test_connect_password_auth(self, mock_sleep, mock_rocketchat):
        """Test connecting to RocketChat with password auth"""
        # Create config with password auth
        config = Mock()
        config.has_token_auth.return_value = False
        config.has_password_auth.return_value = True
        config.username = 'testuser'
        config.password = 'testpass'
        config.server = 'https://test.rocket.chat'
        config.polite_pause = 1
        
        exporter = RocketChatExporter(config, self.logger)
        
        mock_rocket_instance = Mock()
        mock_me_response = Mock()
        mock_me_response.status_code = 200
        mock_rocket_instance.me.return_value = mock_me_response
        mock_rocketchat.return_value = mock_rocket_instance
        
        exporter.connect()
        
        mock_rocketchat.assert_called_once_with(
            user='testuser',
            password='testpass',
            server_url='https://test.rocket.chat'
        )
        self.assertEqual(exporter.rocket, mock_rocket_instance)
    
    @patch('export_history.sleep')
    def test_connect_no_auth(self, mock_sleep):
        """Test that connect raises error when no auth is configured"""
        # Create config with no auth
        config = Mock()
        config.has_token_auth.return_value = False
        config.has_password_auth.return_value = False
        config.server = 'https://test.rocket.chat'
        config.polite_pause = 1
        
        exporter = RocketChatExporter(config, self.logger)
        
        with self.assertRaises(ExportError) as context:
            exporter.connect()
        
        self.assertIn('No valid authentication credentials', str(context.exception))
    
    def test_call_history_api_channels(self):
        """Test calling channels history API"""
        self.exporter.rocket = Mock()
        t_oldest = datetime.datetime(2024, 1, 1, 0, 0, 0)
        t_latest = datetime.datetime(2024, 1, 1, 23, 59, 59)
        
        self.exporter._call_history_api('ch1', 'channels', t_oldest, t_latest)
        
        self.exporter.rocket.channels_history.assert_called_once()
    
    def test_call_history_api_groups(self):
        """Test calling groups history API"""
        self.exporter.rocket = Mock()
        t_oldest = datetime.datetime(2024, 1, 1, 0, 0, 0)
        t_latest = datetime.datetime(2024, 1, 1, 23, 59, 59)
        
        self.exporter._call_history_api('gr1', 'groups', t_oldest, t_latest)
        
        self.exporter.rocket.groups_history.assert_called_once()
    
    def test_call_history_api_invalid_type(self):
        """Test that invalid channel type raises error"""
        self.exporter.rocket = Mock()
        t_oldest = datetime.datetime(2024, 1, 1, 0, 0, 0)
        t_latest = datetime.datetime(2024, 1, 1, 23, 59, 59)
        
        with self.assertRaises(ExportError):
            self.exporter._call_history_api('ch1', 'invalid', t_oldest, t_latest)
    
    def test_handle_api_error_rate_limit(self):
        """Test handling rate limit errors"""
        history_data = {
            'success': False,
            'error': 'error-too-many-requests [error-too-many-requests] You must wait 60 seconds'
        }
        
        with patch('export_history.sleep'):
            with self.assertRaises(RateLimitError):
                self.exporter._handle_api_error(history_data, 1)
    
    def test_handle_api_error_unknown(self):
        """Test handling unknown errors"""
        history_data = {
            'success': False,
            'error': 'unknown-error'
        }
        
        with self.assertRaises(ExportError):
            self.exporter._handle_api_error(history_data, 1)
    
    def test_calculate_start_time_with_global_start(self):
        """Test calculating start time with global start time"""
        channel_data = {
            'begintime': datetime.datetime(2024, 1, 1),
            'lastsaved': NULL_DATE
        }
        start_time = datetime.datetime(2023, 12, 1)
        
        result = self.exporter._calculate_start_time(channel_data, start_time)
        self.assertEqual(result, datetime.datetime(2024, 1, 1))
    
    def test_calculate_start_time_from_last_saved(self):
        """Test calculating start time from last saved"""
        channel_data = {
            'begintime': datetime.datetime(2024, 1, 1),
            'lastsaved': datetime.datetime(2024, 1, 10)
        }
        
        result = self.exporter._calculate_start_time(channel_data, None)
        self.assertEqual(result, datetime.datetime(2024, 1, 10) + datetime.timedelta(microseconds=1))
    
    @patch('builtins.open', new_callable=mock_open)
    def test_save_messages(self, mock_file):
        """Test saving messages to file"""
        date = datetime.datetime(2024, 1, 15)
        room_name = 'general'
        content = '{"messages": []}'
        
        self.exporter._save_messages(date, room_name, content)
        
        mock_file.assert_called_once()
        call_args = mock_file.call_args[0]
        self.assertTrue(call_args[0].endswith('2024-01-15-general.json'))
    
    @patch('export_history.sleep')
    def test_get_history_with_retry_success(self, mock_sleep):
        """Test successful history fetch"""
        self.exporter.rocket = Mock()
        
        mock_response = Mock()
        mock_response.json.return_value = {'success': True, 'messages': []}
        self.exporter._call_history_api = Mock(return_value=mock_response)
        
        t_oldest = datetime.datetime(2024, 1, 1)
        t_latest = datetime.datetime(2024, 1, 1, 23, 59, 59)
        
        result = self.exporter._get_history_with_retry('ch1', 'channels', t_oldest, t_latest)
        
        self.assertEqual(result, mock_response)
    
    @patch('export_history.sleep')
    def test_get_history_with_retry_json_error(self, mock_sleep):
        """Test retry on JSON decode error"""
        self.exporter.rocket = Mock()
        
        mock_response = Mock()
        mock_response.json.side_effect = [
            json.decoder.JSONDecodeError('test', 'doc', 0),
            json.decoder.JSONDecodeError('test', 'doc', 0),
            {'success': True, 'messages': []}
        ]
        self.exporter._call_history_api = Mock(return_value=mock_response)
        
        t_oldest = datetime.datetime(2024, 1, 1)
        t_latest = datetime.datetime(2024, 1, 1, 23, 59, 59)
        
        self.exporter._get_history_with_retry('ch1', 'channels', t_oldest, t_latest)
        
        self.assertEqual(mock_response.json.call_count, 3)
    
    @patch('export_history.sleep')
    def test_export_room_saves_state_per_day(self, mock_sleep):
        """Test that export_room saves state after each day's export"""
        # Setup exporter with a mock state_manager
        self.exporter.state_manager = Mock()
        channel_id = 'ch1'
        channel_data = {
            'name': 'general',
            'type': 'channels',
            'begintime': datetime.datetime(2024, 1, 1),
            'lastmessage': datetime.datetime(2024, 1, 3),
            'lastsaved': NULL_DATE
        }
        # Mock the room_state dictionary
        self.exporter.state_manager.room_state = {channel_id: channel_data.copy()}
        start_time = datetime.datetime(2024, 1, 1)
        end_time = datetime.datetime(2024, 1, 3)

        # Mock _calculate_start_time to start at begintime
        self.exporter._calculate_start_time = Mock(return_value=datetime.datetime(2024, 1, 1))
        
        # Mock _get_history_with_retry to return a response with messages
        mock_response = Mock()
        mock_response.json.return_value = {'messages': ['msg1']}
        mock_response.text = '{"messages": ["msg1"]}'
        self.exporter._get_history_with_retry = Mock(return_value=mock_response)
        
        # Mock _save_messages
        self.exporter._save_messages = Mock()

        # Call the method we're testing
        self.exporter.export_room(channel_id, channel_data, start_time, end_time)

        # Should save state twice (for two days: 2024-01-01 and 2024-01-02)
        # The test will fail if state isn't saved after each day
        self.assertEqual(self.exporter.state_manager.save.call_count, 2)
        
        # Verify that the state manager's room_state was updated to the last day
        # It should be the last day's end time
        expected_last_day = datetime.datetime(2024, 1, 2, 23, 59, 59, 999000)
        self.assertEqual(self.exporter.state_manager.room_state[channel_id]['lastsaved'].date(), 
                        expected_last_day.date())
        
    @patch('export_history.sleep')
    def test_export_room_partial_resume(self, mock_sleep):
        """Test that export_room can resume from a partially completed download"""
        # Setup exporter with a mock state_manager
        self.exporter.state_manager = Mock()
        channel_id = 'ch1'
        
        # Create initial channel data - a channel with 3 days of data
        # where we've already downloaded the first day
        first_day = datetime.datetime(2024, 1, 1)
        last_day = datetime.datetime(2024, 1, 3)
        first_day_end = datetime.datetime(2024, 1, 1, 23, 59, 59, 999000)
        
        channel_data = {
            'name': 'general',
            'type': 'channels',
            'begintime': first_day,
            'lastmessage': last_day,
            'lastsaved': first_day_end  # We've already downloaded the first day
        }
        
        # Mock the room_state dictionary
        self.exporter.state_manager.room_state = {channel_id: channel_data.copy()}
        
        # We're not setting a specific start time, so it should resume from lastsaved
        start_time = None
        end_time = last_day
        
        # Mock _calculate_start_time to return the timestamp after the first day
        day_two_start = first_day_end + datetime.timedelta(microseconds=1)
        self.exporter._calculate_start_time = Mock(return_value=day_two_start)
        
        # Mock _get_history_with_retry to return a response with messages
        mock_response = Mock()
        mock_response.json.return_value = {'messages': ['msg1']}
        mock_response.text = '{"messages": ["msg1"]}'
        self.exporter._get_history_with_retry = Mock(return_value=mock_response)
        
        # Mock _save_messages
        self.exporter._save_messages = Mock()

        # Call the method we're testing
        self.exporter.export_room(channel_id, channel_data, start_time, end_time)

        # Should save state twice (for day two and day three)
        # Day one was already downloaded (lastsaved = first_day_end)
        # So we only download days 2 and 3, saving state after each
        self.assertEqual(self.exporter.state_manager.save.call_count, 2)
        
        # Verify that the state manager's room_state was updated to the last day processed
        # Should be January 3rd (the final day processed)
        expected_last_saved = datetime.datetime(2024, 1, 3, 23, 59, 59, 999000)
        self.assertEqual(self.exporter.state_manager.room_state[channel_id]['lastsaved'].date(), 
                        expected_last_saved.date())
        
        # Verify that _get_history_with_retry was called twice (for day two and day three)
        # Day one was already saved, so we process days 2 and 3
        self.assertEqual(self.exporter._get_history_with_retry.call_count, 2)


if __name__ == '__main__':
    unittest.main()
