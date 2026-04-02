#!/usr/bin/env python
import json
import struct
import numpy as np
from litework import python_analysis_tools as PAT, ArmatureStruct
import warnings
from redis import StrictRedis

'''
author: Samuel James Boyer
gmail: sam.james.boyer@gmail.com

this file contains a collection of functions used in the python node
the node is essentially a wrapper for these functions. these functions
are not implemented in the node itself so they can be tested using pytest.
brandnodes are designed to only be launched by the supervisor, and are therefore 
unnecessarily difficult to test. This is a work around

ALSO! BECAUSE ALL THESE METHODS WILL BE WRAPPED, ALL WARNINGS ARE REPLACED WITH "WarningError"s. THE WRAPPING FUNCTION
SHOULD HANDLE THESE WARNINGS APPROPRIATELY TO CRASH/NOCRASH THE SYSTEM AS NEEDED. REPLACING WARNINGS WITH ERRORS
ALSO MAKES PYTESTNG EASIER
'''

INIT_FIELD = "STREAM_DTYPES"

#class used in place of a warning because this will be wrapped. raises an error instead of a warning
class WarningError(Exception):
    pass 

# stream heads should be a dict of dicts, where key is the stream name and the dict is a dictionary where the key is the redis key name, and the value is the dtype 

#MUST TAKE STREAM IDS AS A PARAM AND UPDATE IT. SHOULDN'T BE EXPODED TO THE NODE END WRAPPER BUT NEEDED HERE
def __set_stream_dtypes__(persistant_database:StrictRedis, stream_heads:dict, stream_name:str, info:dict):
    """
    places a stream init into the persistent database that will contain a dictionary of dtypes for the stream
    """
    #check to see if an init stream already exists for this stream
    
    init_name = f"{stream_name}_init"
    for key, value in info.items():
        if PAT.is_supported(value) is False:
            raise Exception(f"the dtype {value} for key {key} in stream {stream_name} is not supported. please use a supported dtype.")
    json_data = json.dumps(info).encode()
    stream_heads[init_name] = json_data
    persistant_database.hset(INIT_FIELD, init_name, json_data)

def __get_stream_dtypes__(persistant_database:StrictRedis, stream_name:str, dtype_cache:dict):
    """
    get the stream dtypes as a dictionary. this will be cached in the pynode for quick access
    """
    init_name = f"{stream_name}_init"
    if persistant_database.hexists(INIT_FIELD, init_name):
        dtype_data = persistant_database.hget(INIT_FIELD, init_name)
        dtype_data = json.loads(dtype_data.decode())
        dtype_cache[stream_name] = dtype_data
        return dtype_data
    raise KeyError(f"stream {stream_name} does not have a stream init entry in the persistent database. did you forget to set it?")

#ALSO NEEDS TO RECIEVE THE HEAD IDS AND UPDATE THEM 
def __read_latest__(realtime_database:StrictRedis, stream_name:str, stream_heads:dict):
    """
    reads the latest entry from the stream. won't read duplicates and will return null instead
    """

    last_entry = realtime_database.xrevrange(stream_name, '+', '-', count=1)
    # get the id by only looking at the linux epoch time since all entries will share that
    if len(last_entry) != 0:
        redis_time_id = last_entry[0][0].decode()

        # if the this stream hasn't been tracked yet or the entry is newer than the last entry, return entry and update the tracker
        if stream_name not in stream_heads or stream_heads[stream_name] != redis_time_id:
            stream_heads[stream_name] = redis_time_id
            return last_entry[0]
    return None

# take a series of stream entries and decode them into kvps with the time stamp as index 1 and the value dictionary as index 2 
def decode(persistant_database:StrictRedis, redis_entries:list, stream_name:str, dtype_cache:dict, dtype = None):
    #check to see if a dtype is provided
    if dtype is None and stream_name not in dtype_cache:
        dtype = get_stream_dtypes(persistant_database, stream_name, dtype_cache)

    decoded_entries = PAT.decode_entries(redis_entries, dtype)
    return decoded_entries
            
#method that takes accepted formats and encodes them appropriately
def encode_from_dtype(data, dtype):
    try:
        if dtype == "serial":
            encoded_data = json.dumps(data)
            return encoded_data
        else:
            try:
                encoded_data = np.array(data, dtype=dtype).tobytes()
                return encoded_data
            except ValueError:
                struct_format = PAT.get_struct_format(dtype)
                encoded_data = struct.pack(struct_format, data)
                return encoded_data
    except Exception as e:
        print(f"could not encode data. original error: {e}")

'''
data handling:
numpy or array type: if the data is an arraylike and has tobytes, then it is converted to bytes and sent to the stream
dict type: if the data is a dict, then it is pickled and sent to the stream
int type: if the data is an int, then it is converted to a struct and sent to the stream
float type: if the data is a float, then it is converted to a struct and sent to the stream
else: if the data is none of the above, then it is converted to a json and sent to the stream
'''

def group_encode(persistant_database:StrictRedis, stream_name:str, cached_dtypes:dict, data:dict, dtype=None) -> dict:
    """
    use the stream dtypes or a dtype dict to encode a dictionary of data
    """
    #check if the dtype can be gotten from the stream or is provided
    if dtype is None and stream_name not in cached_dtypes:
        dtype = get_stream_dtypes(persistant_database, stream_name, cached_dtypes)

    encoded_data_dict = {}
    for key, value in data.items():
        try:
            key_dtype = dtype[key]
            encoded_data_dict[key] = encode_from_dtype(value, key_dtype)
        except (KeyError, TypeError):
            encoded_data_dict[key] = encode_from_dtype(value, dtype)
        except Exception as e:
            print(f"could not serialize data. original error: {e}")
    return encoded_data_dict
