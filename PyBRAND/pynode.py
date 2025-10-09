import sys
import argparse
import signal
import json
import sys
from . import pynode_tools as PNT
import redis
import builtins
import traceback


class BRANDNode():
    def __init__(self):
        # parse input arguments
        parser = argparse.ArgumentParser()
        parser.add_argument('-n', '--nickname', type=str, required=True, default='node')
        parser.add_argument('-i', '--host', type=str, required=True, default='localhost')
        parser.add_argument('-p', '--port', type=str, required=True, default=6379)
        parser.add_argument('-a', '--password', type=str, required=False)
        args = vars(parser.parse_args())
        self.NAME = args["nickname"]
        args.pop("nickname")

        # connect to Redis
        self.realtime_database, self.persistant_database = self.connect_to_redis(**args)

        # initialize parameters
        self.supergraph_id = '0-0'
        self.parameters = self.get_parameters()

        self.__stream_heads__ = {}  # dictionary to track the latest read entry id for each stream
        self.__precision_heads__ = {}  # dictionary to track the latest read entry id for each precision stream
        self.__cached_dtypes__ = {}  # cache for dtypes to avoid redundant lookups
        

        signal.signal(signal.SIGTERM, self.terminate)

        #silence all print statements based on silence parameters. I lowkey think this might be a bad feature
        if self.parameters is not None:
            self.silence = self.parameters.get('silence', False)
        else:
            self.silence = False
            
        print(f"[{self.NAME}] Silence: {self.silence}")
        '''
        builtins._original_print = builtins.print
        def custom_print(*args, **kwargs):
            if not self.silence:
                builtins._original_print(*args, **kwargs)
        builtins.print = custom_print
        '''

        if not self.persistant_database.exists("SCRIPTS"):
            #throw error
            print(f"[{self.NAME}] Error: SCRIPTS not found in Redis. Please set them up.")
            pass
        else:
            sha1_dict = self.persistant_database.hgetall("SCRIPTS")
            self.pradd = sha1_dict.get(b"PRADD")
            self.prange_sha1_hash = sha1_dict.get(b"PRANGE")
            self.prevrange_sha1_hash = sha1_dict.get(b"PREVRANGE")

    def connect_to_redis(self, **kwargs):
        """
        Establish connection to Redis and post initialized status to respective Redis stream
        If we supply a -h flag that starts with a number, then we require a -p for the port
        If we fail to connect, then exit status 1
        # If this function completes successfully then it executes the following Redis command:
        # XADD nickname_state * code 0 status "initialized"
        """

        try:
            if "socket" in kwargs:
                #r = redis.StrictRedis(unix_socket_path=redis_socket)
                print("redis socket isn't currently implemented on windows and will never be lmao")
                #print(f"[{self.NAME}] Redis connection established on socket:"f" {redis_socket}")

            r_temp = redis.StrictRedis(**kwargs, db=0)
            r_pers = redis.StrictRedis(**kwargs, db=1)
            #print(f"[{self.NAME}] Redis connection established on host:
        except ConnectionError as e:
            print(f"[{self.NAME}] Error with Redis connection, check again: {e}")
            sys.exit(1)

        return r_temp, r_pers

    def precision_add(self, name:str, timestamp:float, value):
        self.realtime_database.evalsha(self.pradd, 1, name, timestamp, value)
    
    def precision_query(self, name:str, start:float, stop:float):
        return self.realtime_database.evalsha(self.prange_sha1_hash, 1, name, start, stop)

    def get_unique_top(self, name:str):
        """
        gets the unique top value from the stream. this is used to get the latest entry in the stream. 
        """
        reply = self.realtime_database.evalsha(self.prevrange_sha1_hash, 1, name, 0, 0) #needs to have a with scores arg to work
        #maybe all of them should have a with scores arg


    def set_stream_dtypes(self, stream_name:str, dtype:dict):
        """
        store the encoding dtypes for a stream in the persistant database. used for easier encoding and decoding. 
        creates hastable named {stream_name}_init with the dype details 
        """
        PNT.__set_stream_dtypes__(self.persistant_database, self.__stream_heads__, stream_name, dtype)

    def get_stream_dtypes(self, stream_name:str):
        """
        tries to get the dtypes of the stream from the cache, then the persistant database
        """
        if stream_name not in self.__cached_dtypes__:
            return PNT.__get_stream_dtypes__(self.persistant_database, stream_name)
        else:
            return self.__cached_dtypes__[stream_name]


    # get the latest enread entry from the redis stream
    def read_latest(self, stream_name:str):
        """
        reads the latest entry from the stream. won't read duplicates and will return null instead 
        """
        return PNT.__read_latest__(self.realtime_database, stream_name, self.__stream_heads__)

    # take a series of stream entries and decode them into kvps with the time stamp as index 1 and the value dictionary as index 2 
    def decode(self, redis_entries:list, stream_name = None, dtype = None):
        """
        decodes the stream entries into a list of dictionaries using the stream init or the provided dtype. 
        """
        return PNT.decode(self.persistant_database, redis_entries, stream_name, dtype)

    def encode_from_dtype(self, data, dtype):
        """
        encodes the data from the dype 
        """
        PNT.encode_from_dtype(data, dtype)

    def group_encode(self, stream_name: str, data:dict, dtype=None):
        """
        use the stream dtypes or a dtype dict to encode a dictionary of data
        """
        PNT.group_encode(self.persistant_database, stream_name, self.__cached_dtypes__, data, dtype)

    def get_parameters(self):
        """
        gets the node parameters from the persistant database. 
        """
        if not self.persistant_database.exists("PARAMETERS"):
            print(f"[{self.NAME}] Parameters not found in Redis. Please set them up.")
            return None

        if self.persistant_database.hget("PARAMETERS", self.NAME) is None:
            print(f"[{self.NAME}] Parameters not found in Redis. Please set them up.")
            return None
        return json.loads(self.persistant_database.hget("PARAMETERS", self.NAME).decode())

    def run(self):
        """
        runs the node. this function can be overridden by the user, but be sure to implement the error tracking logic.
        """
        try:
            while True:
                self.work()
        except Exception:
            #uncaught error occured. logging it to the redis error stream before exiting
            error = traceback.format_exc()
            print(f"Uncaught error occured during runtime. Error: {error}")
            self.realtime_database.xadd("error_stream", {self.NAME: error})

    def work(self):
        """
        meant to be overridden by the user. this is the main loop that will be run by the node. 
        """
        pass

    # meant to be overridden 
    def terminate(self, sig, frame):
        #logging.info('SIGINT received, Exiting')
        self.realtime_database.close()
        # self.sock.close()
        sys.exit(0)

    def cleanup(self):
        # Does whatever cleanup is required for when a SIGINT is caught
        # When this function is done, it wriest the following:
        #     XADD nickname_state * code 0 status "done"
        pass
